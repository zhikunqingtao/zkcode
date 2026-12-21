//! zk-llm 错误类型——可重试 / 致命二分与分类语义。

/// LLM 提供商调用错误。
///
/// 可重试分类对齐旧 `LlmApiException` 语义（`OpenAiCompatibleProvider.
/// handleErrorResponse`：`code == 429 || code >= 500` 为可重试；`IOException` /
/// 流读错误为可重试；解析与请求构造为致命）：
///
/// - **可重试**（[`ProviderError::is_retryable`] == `true`）：HTTP 429 / 5xx、
///   网络层失败（连接失败、连接/读超时，[`ProviderError::Network`]）。
/// - **致命**：HTTP 401 / 403 / 400 等请求侧错误、SSE chunk 解析失败
///   （[`ProviderError::Parse`]）、配置错误（[`ProviderError::Config`]）。
///
/// # 密钥安全不变量
///
/// 所有变体的 `Display` 输出**不得包含 API key 明文**：网络错误消息来自
/// reqwest 错误（只含 URL 与原因，key 在 `Authorization` 请求头中，不进入
/// 错误链）；HTTP 错误消息取自服务端响应体 `error.message`；其余变体消息
/// 均为本地静态描述。新增错误来源时必须维持该不变量。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProviderError {
    /// HTTP 响应状态非 2xx。
    ///
    /// `retryable` 由状态码推断（429 / 5xx 为 `true`，对齐旧
    /// `handleErrorResponse`）；`retry_after_ms` 仅 429 且响应携带数字型
    /// `Retry-After` 头时为 `Some`（HTTP-date 形式不解析，对齐旧实现）。
    #[error("provider http error ({status}): {message}")]
    Http {
        /// HTTP 状态码。
        status: u16,
        /// 服务端错误消息（响应体 `error.message`，缺失时为 `HTTP {status}`）。
        message: String,
        /// 重试等待毫秒（仅 429 且有数字型 `Retry-After` 时存在）。
        retry_after_ms: Option<u64>,
        /// 是否可重试（429 / 5xx 为 `true`）。
        retryable: bool,
    },
    /// Stream failure declared by the provider or detected by the protocol adapter.
    #[error("provider stream error ({code}): {message}")]
    Stream {
        /// Provider or adapter code; unknown codes never imply retryability.
        code: String,
        /// Bounded provider diagnostic.
        message: String,
    },
    /// 通用网络层错误。Chat Completions 适配器将无法排除已发送的中断转为 Stream。
    ///
    /// 恒为可重试（对齐旧 Java：`OkHttp` `IOException` → `retryable = true`）。
    #[error("provider network error: {message}")]
    Network {
        /// reqwest 错误描述（不含 API key——见模块文档密钥安全不变量）。
        message: String,
    },
    /// Connection establishment failed before a provider response was available.
    #[error("provider connection error: {message}")]
    Connect {
        /// Transport description, without request headers or credentials.
        message: String,
    },
    /// 请求在完成前被协作取消。
    ///
    /// 注意：取消路径由 [`crate::provider`] 的流层静默处理（直接终止流、
    /// 不产出 [`crate::provider::ProviderEvent::Error`]），本变体保留给
    /// 需要显式区分取消语义的调用方（如建立期失败诊断）。
    #[error("provider call cancelled")]
    Cancelled,
    /// A local request validation failure before any LLM network dispatch.
    #[error("provider preflight rejected: {message}")]
    Preflight {
        /// Machine-readable local validation failure.
        message: String,
    },
    /// SSE chunk 或响应体解析失败（致命——不重试）。
    #[error("provider parse error: {message}")]
    Parse {
        /// 解析失败描述（含 serde 错误信息，不含请求体全文）。
        message: String,
    },
    /// 提供商配置错误：`base_url` 非法、请求体无法构建等（致命）。
    #[error("provider configuration error: {message}")]
    Config {
        /// 配置问题描述（不含密钥）。
        message: String,
    },
}

/// Explicit prompt length rejection. Generic token quotas, rate limits and
/// oversized media do not establish that the input exceeded the model window.
#[must_use]
pub fn is_context_length_rejection(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    [
        "prompt_too_long",
        "prompt is too long",
        "prompt too long",
        "context_length_exceeded",
        "context length exceeded",
        "maximum context length",
        "exceeds the context length",
    ]
    .iter()
    .any(|marker| lower.contains(marker))
}

impl ProviderError {
    /// Preserve typed connection-establishment failures for the small retry budget.
    #[must_use]
    pub fn from_transport(error: reqwest::Error) -> Self {
        let connect = error.is_connect();
        // Only emit typed causes. Source strings can include URLs or credentials.
        if tracing::enabled!(tracing::Level::DEBUG) {
            let mut source = std::error::Error::source(&error);
            let mut depth = 0_u8;
            let mut io_kind = None;
            while let Some(cause) = source.filter(|_| depth < 16) {
                depth += 1;
                if let Some(io) = cause.downcast_ref::<std::io::Error>() {
                    io_kind = Some(io.kind());
                    break;
                }
                source = cause.source();
            }
            tracing::debug!(
                connect,
                timeout = error.is_timeout(),
                body = error.is_body(),
                decode = error.is_decode(),
                depth,
                ?io_kind,
                "LLM transport failure"
            );
        }
        let message = error.without_url().to_string();
        if connect {
            Self::Connect { message }
        } else {
            Self::Network { message }
        }
    }

    /// Stable public provider diagnostic; retryability remains the error's own decision.
    #[must_use]
    pub fn diagnostic_code(&self) -> &'static str {
        match self {
            Self::Http { status: 402, .. } => "PROVIDER_PAYMENT_REQUIRED",
            Self::Http { status: 403, .. } => "PROVIDER_FORBIDDEN",
            Self::Http { status: 429, .. } => "PROVIDER_RATE_LIMITED",
            Self::Http { .. } => "PROVIDER_ERROR",
            Self::Connect { .. } => "PROVIDER_UNREACHABLE",
            Self::Stream { code, .. } if code == "MODEL_CONTENT_FILTERED" => {
                "MODEL_CONTENT_FILTERED"
            }
            Self::Stream { code, .. } if code == "TRUNCATED_TOOL_CALLS" => "TRUNCATED_TOOL_CALLS",
            Self::Stream { code, .. }
                if code == "INVALID_MODEL_FINISH" || code == "INVALID_TOOL_CALL_BATCH" =>
            {
                "PROVIDER_ERROR"
            }
            Self::Stream { code, .. }
                if matches!(
                    code.as_str(),
                    "INTERRUPTED_CHAT_STREAM"
                        | "INCOMPLETE_CHAT_STREAM"
                        | "INTERRUPTED_RESPONSES_STREAM"
                        | "INCOMPLETE_RESPONSES_STREAM"
                        | "INTERRUPTED_ANTHROPIC_STREAM"
                        | "INCOMPLETE_ANTHROPIC_STREAM"
                        | "GENERATION_RESPONSE_INTERRUPTED"
                        | "GENERATION_WRITE_TIMEOUT"
                        | "INCOMPLETE_MODEL_STREAM"
                ) =>
            {
                "MODEL_RESPONSE_INTERRUPTED"
            }
            _ => "query_error",
        }
    }

    /// 按旧 `handleErrorResponse` 语义从 HTTP 状态构造错误。
    ///
    /// `retryable` 规则：`status == 429 || status >= 500`；`retry_after_ms`
    /// 由调用方仅在 429 且能解析出数字型 `Retry-After` 时传入。
    #[must_use]
    pub fn http(status: u16, message: String, retry_after_ms: Option<u64>) -> Self {
        Self::Http {
            status,
            message,
            retry_after_ms,
            retryable: status == 429 || status >= 500,
        }
    }

    /// 是否可重试（超时 / 429 / 5xx / 连接失败 → `true`；401 / 403 / 400 /
    /// 解析错误 / 取消 / 配置错误 → `false`）。
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Http {
                status: 400..=403, ..
            }
            | Self::Cancelled
            | Self::Parse { .. }
            | Self::Config { .. }
            | Self::Preflight { .. } => false,
            Self::Http { retryable, .. } => *retryable,
            Self::Stream { code, .. } => {
                matches!(code.as_str(), "server_error" | "rate_limit_exceeded")
            }
            Self::Network { .. } | Self::Connect { .. } => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn transport_diagnostic_does_not_reveal_url_credentials() {
        let error = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .get("http://127.0.0.1:1/?api_key=zk-secret-canary")
            .send()
            .await
            .unwrap_err();
        let classified = ProviderError::from_transport(error);
        assert!(!classified.to_string().contains("zk-secret-canary"));
        assert!(matches!(classified, ProviderError::Connect { .. }));
    }

    #[test]
    fn http_retryable_classification_matches_legacy() {
        // 对齐旧 handleErrorResponse：429 / 5xx 可重试；401 / 403 / 400 / 404 致命。
        for status in [429u16, 500, 502, 503, 529] {
            let err = ProviderError::http(status, format!("HTTP {status}"), None);
            assert!(err.is_retryable(), "status {status} should be retryable");
        }
        for status in [400u16, 401, 403, 404, 422] {
            let err = ProviderError::http(status, format!("HTTP {status}"), None);
            assert!(!err.is_retryable(), "status {status} should be fatal");
        }
        for status in [400, 401, 402, 403] {
            assert!(
                !ProviderError::Http {
                    status,
                    message: "deterministic rejection".into(),
                    retry_after_ms: None,
                    retryable: true,
                }
                .is_retryable()
            );
        }
    }

    #[test]
    fn category_retryable_flags() {
        assert!(
            ProviderError::Network {
                message: "connect timeout".into()
            }
            .is_retryable()
        );
        assert!(
            !ProviderError::Parse {
                message: "bad json".into()
            }
            .is_retryable()
        );
        assert!(
            !ProviderError::Config {
                message: "no api key".into()
            }
            .is_retryable()
        );
        assert!(!ProviderError::Cancelled.is_retryable());
    }

    #[test]
    fn display_carries_status_and_message() {
        let err = ProviderError::http(429, "Requests rate limit exceeded".into(), Some(1200));
        let rendered = err.to_string();
        assert!(rendered.contains("429"));
        assert!(rendered.contains("Requests rate limit exceeded"));
    }
}
