//! zk-llm 将引擎的 [`ChatRequest`] 转换为对应渠道的 HTTP 请求，
//! 再将响应归一化为 [`ProviderEvent`] 事件流。
//!
//! 会话、能力、预算和降级链使用本地模型 ID。渠道前缀只在构建请求时转换，
//! 以便按量渠道与订阅渠道即使共用上游模型 ID，也能选择各自的端点和凭据。
//! 注册表统一控制重试和降级，已开始生成或交付状态不明的流不会透明重发。
//!
//! # 模块导航
//!
//! - [`provider`]：`ChatProvider` trait + `ChatRequest` / `ProviderEvent` /
//!   `FinishReason`（归一化）。
//! - [`openai_compat`]：`OpenAiCompatProvider` + `sse_event_stream` +
//!   共享 HTTP client。
//! - [`responses`]：直连 `OpenAI` 与特定 `ZenMux` 模型的 Responses 协议。
//! - [`config`]：渠道目录、环境变量解析、模型别名和默认值。
//! - [`registry`]：`ProviderRegistry`（model → provider 路由 + 熔断 + 降级链，
//!   自身即 `ChatProvider`）。
//! - [`anthropic`]：`AnthropicProvider`（原生 Messages API + 六类 SSE 事件）。
//! - [`cache`]：prompt caching 缓存断点（`SystemPrompt` 分段 + 工具定义内建/MCP
//!   分界下标折算；注入面为 `Anthropic` 专属）。
//! - [`breaker`]：`CircuitBreaker`（连续 3 次 5xx → 30s degraded）。
//! - [`retry`]：`RetryPolicy` / `RetryState` / `wait_for_retry`（同 provider
//!   指数退避 + 25% jitter + `Retry-After`，对照旧 `ApiRetryService`）。
//! - [`models`]：内置模型能力表（`ModelCapabilities` / `capabilities_for` /
//!   `max_output_tokens_for`，对照旧 `ModelRegistry.BUILTIN_MODELS`）。
//! - [`vision_router`]：视觉模型路由（图片消息 + 当前模型不支持图片时的
//!   单请求级模型切换，对照旧 `VisionModelRouter`）。
//! - [`secret`]：`ApiKey`。
//! - [`error`]：`ProviderError`。

pub mod anthropic;
pub mod breaker;
pub mod cache;
mod clock;
pub mod config;
pub mod error;
mod generation_transport;
pub mod ledger;
mod model_cooldown;
pub mod models;
pub mod openai_compat;
pub mod payload_guard;
pub mod provider;
pub mod registry;
pub mod request_options;
pub mod responses;
pub mod retry;
pub mod secret;
mod summary_transport;
pub mod swappable;
mod usage;
mod user_images;
pub mod vision_router;

pub use anthropic::AnthropicProvider;
pub use breaker::{BreakerState, CircuitBreaker, DEGRADE_WINDOW_MS, FAILURE_THRESHOLD};
pub use cache::{
    EPHEMERAL, SystemPrompt, SystemPromptSegment, ToolOrigin, ephemeral_cache_control,
    first_mcp_index, tool_cache_breakpoint,
};
pub use config::{
    ANTHROPIC_BASE_URL, DASHSCOPE_BASE_URL, DEFAULT_MODEL, FALLBACK_CHAIN_ENV, OPENAI_BASE_URL,
    PROVIDER_CATALOG, PROVIDER_ENV_PREFIX, ProviderConfig, ProviderProtocol, declared_models,
    has_provider_env, provider_configs_from_env,
};
pub use error::ProviderError;
pub use ledger::{
    LlmCallFinished, LlmCallObserver, LlmCallStarted, LlmCallStatus, LlmExecutionAttribution,
};
pub use models::{
    BUILTIN_MODELS, DEFAULT_CAPABILITIES, ModelCapabilities, capabilities_for, is_known_model,
    max_output_tokens_for,
};
pub use openai_compat::{OpenAiCompatProvider, shared_http_client, sse_event_stream};
pub use provider::{
    ChatMessage, ChatProvider, ChatRequest, FinishReason, ImageSource, ProviderEvent,
    ProviderResponseState, Role, SummaryThinkingMode, ThinkingMode, ToolCallRequest, ToolSpec,
};
pub use registry::{MAX_FALLBACK_DEPTH, ProviderRegistry};
pub use request_options::{
    ReasoningEffort, supported_reasoning_efforts, supported_reasoning_efforts_for_provider,
    validate_reasoning_effort, validate_request_options,
};
pub use retry::{
    BASE_DELAY_MS, CAPACITY_LIMIT_STATUS, DEFAULT_MAX_RETRIES, FOREGROUND_529_RETRY_SOURCES,
    FOREGROUND_QUERY_SOURCE, MAX_529_RETRIES, MAX_DELAY_MS, ModelRetryConfig, RetryPolicy,
    RetryState, retry_config_for, wait_for_retry,
};
pub use secret::{ApiKey, ApiKeyRing, KEY_COOLDOWN_MS};
pub use swappable::SwappableProvider;
pub use vision_router::{
    DEEPSEEK_VISION_MODEL, FALLBACK_VISION_MODEL, VisionProviderView, resolve_vision_model,
};

/// 骨架连续性测试：验证 crate 编译、workspace lints 接线与 test harness 加载。
#[test]
fn crate_boots() {
    // 模块树完整性：核心类型均可命名（编译期即验证，此处保底运行期引用）。
    let _ = Role::User.as_str();
    let request = ChatRequest::new("qwen3.8-max-0902");
    assert_eq!(request.model, "qwen3.8-max-0902");
    assert_eq!(
        FinishReason::from_openai("stop").as_str(),
        "end_turn",
        "finish_reason normalization must stay wired"
    );
}
