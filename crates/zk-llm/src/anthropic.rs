//! `Anthropic` 原生 Provider：Messages API 请求构建与六类 SSE 事件解析。
//!
//! 逐字段对照旧 `llm/impl/AnthropicProvider.java`：
//!
//! - 请求（`buildRequestBody` L145-186 / `executeStreamRequest` L189-200）：
//!   `POST {base_url}/v1/messages`，头 `x-api-key` + `anthropic-version:
//!   2023-06-01` + `content-type: application/json`；体字段顺序 `model` /
//!   `max_tokens` / `stream:true` / `system`（独立字段 + `cache_control`
//!   ephemeral，空白不发）/ `messages` / thinking 三分支 / `tools`（非空才发）。
//! - prompt caching 双断点（[`crate::cache`]）：`system` 有分段视图时逐段成块、
//!   `cache_control=true` 的段末尾注入 `{"type":"ephemeral"}`（断点 #1——静态
//!   前缀 / 动态后缀分界）；`tools` 在内建/MCP 分界（最后一个内建工具定义）注入
//!   同一标记（断点 #2，旧 `ToolRegistry.getToolDefinitionsWithCacheBreakpoint`
//!   L131-165）。两断点相互独立，且注入点**只在本 provider**——旧
//!   `AnthropicProvider` 是 `@ConditionalOnProperty(llm.provider=anthropic)` 的
//!   独立类，旧 `OpenAiCompatibleProvider.buildOpenAiRequest` 全程无该字段。
//! - thinking 三分支（旧 `ThinkingConfig` sealed interface）：`Enabled` →
//!   `{type:"enabled", budget_tokens: min(max_tokens - 1, 10000)}`（预算缺省
//!   取旧 `ThinkingConfig.DEFAULT_BUDGET_TOKENS`）；`Adaptive` →
//!   `{type:"adaptive"}`；`Disabled` → 不发 thinking，发 `temperature: 1.0`。
//! - HTTP 错误（L196-199）：`retryable = code == 429 || code == 529 ||
//!   code == 503`——比 `OpenAI` 兼容路径**更窄**（500 / 502 在旧实现里致命）。
//! - SSE（`parseAnthropicSSE`）：`event: <type>` 行记录待定事件类型，
//!   空行清空，`data: {json}` 行携带载荷。
//!
//! 消息块按索引跟踪。工具增量必须关联到未关闭的工具块。
//! 用量快照到达后立即上报。只有收到停止原因、全部块已关闭并收到
//! `message_stop` 才发出 [`ProviderEvent::Finish`]，此时引擎才可采用工具草稿。
//! `event: error` 的 overloaded 和 rate limit 映射为 529、429，其余映射为 400。
//! 已开始生成的请求遇到流内错误时禁止透明重放。

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::pin::Pin;

use bytes::Bytes;
use futures::{Stream, StreamExt};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use zk_protocol::model::Usage;

use crate::cache::ephemeral_cache_control;
use crate::config::ProviderConfig;
use crate::error::ProviderError;
use crate::openai_compat::{LineSplitter, shared_http_client};
use crate::provider::{ChatProvider, ChatRequest, FinishReason, ProviderEvent, Role, ThinkingMode};
use crate::secret::ApiKey;

/// `Anthropic` API 版本头值（旧 `anthropic-version: 2023-06-01`）。
pub const ANTHROPIC_VERSION: &str = "2023-06-01";

/// extended thinking 缺省预算（旧 `ThinkingConfig.DEFAULT_BUDGET_TOKENS`）。
pub const DEFAULT_THINKING_BUDGET_TOKENS: u32 = 10_000;

/// `Anthropic` 原生 Messages API Provider。
#[derive(Debug)]
pub struct AnthropicProvider {
    client: reqwest::Client,
    config: ProviderConfig,
}

impl AnthropicProvider {
    /// 以配置 + 注入的共享 client 构造。
    #[must_use]
    pub fn with_client(config: ProviderConfig, client: reqwest::Client) -> Self {
        Self { client, config }
    }

    /// 以配置构造（内部建独立 client；注册表场景请用
    /// [`crate::registry::ProviderRegistry::from_configs`] 共享单例）。
    ///
    /// # Errors
    ///
    /// client 构建失败返回 [`ProviderError::Config`]。
    pub fn new(config: ProviderConfig) -> Result<Self, ProviderError> {
        Ok(Self::with_client(config, shared_http_client()?))
    }
}

/// Messages 端点 URL（`base_url` 去尾斜杠 + `/v1/messages`，对齐旧构造器）。
#[must_use]
pub fn messages_url(base_url: &str) -> String {
    format!("{}/v1/messages", base_url.trim_end_matches('/'))
}

/// 构建已签名请求（密钥在此唯一一次进入 `x-api-key` 头，不入日志 / 错误链）。
fn build_signed_request(
    client: &reqwest::Client,
    url: &str,
    key: &ApiKey,
    body: &Value,
) -> Result<reqwest::Request, ProviderError> {
    client
        .post(url)
        .header("x-api-key", key.expose())
        .header("anthropic-version", ANTHROPIC_VERSION)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .json(body)
        .build()
        .map_err(|e| ProviderError::Config {
            message: format!("anthropic request build failed: {e}"),
        })
}

impl ChatProvider for AnthropicProvider {
    fn provider_name(&self) -> &str {
        &self.config.name
    }

    fn validate_request_options(&self, request: &ChatRequest) -> Result<(), ProviderError> {
        if request.reasoning_effort.is_some() {
            return Err(ProviderError::Preflight {
                message: "UNSUPPORTED_REASONING_EFFORT: Anthropic native adapter supports thinking modes/token budgets, not an unverified effort override".into(),
            });
        }
        crate::validate_request_options(request, &self.config.name)
    }

    fn chat_stream(
        &self,
        request: ChatRequest,
        cancel: CancellationToken,
    ) -> Result<futures::stream::BoxStream<'static, ProviderEvent>, ProviderError> {
        self.validate_request_options(&request)?;
        let url = messages_url(&self.config.base_url);
        if self.config.api_keys.is_empty() {
            return Err(ProviderError::Config {
                message: format!("provider '{}' has empty api key", self.config.name),
            });
        }
        let keys = self.config.api_keys.clone();
        let provider = self.config.name.clone();
        let client = self.client.clone();
        let image_cancel = cancel.clone();
        let byte_source = futures::stream::once(async move {
            let request =
                crate::user_images::prepare_inline_images(request, &provider, image_cancel).await?;
            let body = build_request_body(&request);
            crate::payload_guard::validate(&body, &request.model, request.max_tokens)?;
            crate::user_images::record_dispatched_image_sources(&request);
            let key = keys.next_key().ok_or_else(|| ProviderError::Config {
                message: format!("provider '{provider}' has empty api key"),
            })?;
            let signed = build_signed_request(&client, &url, &key, &body)?;
            let response = crate::generation_transport::send(&client, signed).await?;
            let status = response.status();
            if !status.is_success() {
                if status.as_u16() == 429 {
                    keys.mark_rate_limited(&key);
                }
                let retry_after = response
                    .headers()
                    .get(reqwest::header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let (body_text, diagnostic) =
                    crate::openai_compat::read_bounded_error_body(response).await;
                let mut error =
                    map_anthropic_http(status.as_u16(), &body_text, retry_after.as_deref());
                crate::openai_compat::attach_body_diagnostic(&mut error, diagnostic);
                return Err(error);
            }
            Ok(response)
        })
        .flat_map(
            |result: Result<reqwest::Response, ProviderError>| match result {
                Ok(response) => response
                    .bytes_stream()
                    .inspect(crate::registry::observe_body_read)
                    .map(|r| r.map_err(ProviderError::from_transport))
                    .left_stream(),
                Err(error) => {
                    futures::stream::once(futures::future::ready(Err(error))).right_stream()
                }
            },
        );

        Ok(Box::pin(anthropic_event_stream(byte_source, cancel)))
    }
}

/// `Anthropic` HTTP 错误映射：可重试域为 429 / 529 / 503（旧 L198 逐值等价）。
///
/// 消息提取沿用 `OpenAI` 兼容路径的 `error.message` 约定（`Anthropic` 错误体
/// 同为 `{"type":"error","error":{"type":..,"message":..}}`）。
fn map_anthropic_http(status: u16, body_text: &str, retry_after: Option<&str>) -> ProviderError {
    let message = serde_json::from_str::<Value>(body_text)
        .ok()
        .and_then(|v| {
            v.get("error")
                .and_then(|e| e.get("message"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| format!("HTTP {status}"));
    let retry_after_ms = if matches!(status, 429 | 529) {
        retry_after
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .map(|seconds| seconds.saturating_mul(1000))
    } else {
        None
    };
    ProviderError::Http {
        status,
        message,
        retry_after_ms,
        retryable: matches!(status, 429 | 503 | 529),
    }
}

/// 构建 `Anthropic` Messages 请求体（字段顺序对齐旧 `buildRequestBody`）。
fn build_request_body(request: &ChatRequest) -> Value {
    let mut root = serde_json::Map::new();
    root.insert("model".into(), json!(request.model));
    root.insert("max_tokens".into(), json!(request.max_tokens));
    root.insert("stream".into(), json!(true));
    if !request.stop_sequences.is_empty() {
        root.insert("stop_sequences".into(), json!(request.stop_sequences));
    }

    // system 独立字段 + cache_control ephemeral（费用节省 50-90%，旧 L158-163）；
    // 有分段视图时逐段成块并在可缓存段末尾落断点（prompt caching 断点 #1）。
    let system_blocks = build_system_blocks(request);
    if !system_blocks.is_empty() {
        root.insert("system".into(), Value::Array(system_blocks));
    }

    root.insert(
        "messages".into(),
        Value::Array(convert_messages(&request.messages)),
    );

    // thinking 三分支（旧 L168-178）。
    match request.thinking {
        ThinkingMode::Enabled => {
            let budget = request
                .max_tokens
                .saturating_sub(1)
                .min(DEFAULT_THINKING_BUDGET_TOKENS);
            root.insert(
                "thinking".into(),
                json!({ "type": "enabled", "budget_tokens": budget }),
            );
        }
        ThinkingMode::Adaptive => {
            root.insert("thinking".into(), json!({ "type": "adaptive" }));
        }
        // thinking 关闭时才发 temperature（启用时 Anthropic 要求不带该参数）。
        ThinkingMode::Disabled => {
            root.insert("temperature".into(), json!(1.0));
        }
    }

    // 工具定义（`Anthropic` 形状：name / description / input_schema）+ 内建/MCP
    // 分界处的 cache_control 断点（prompt caching 断点 #2，旧 `ToolRegistry`
    // L153-163：仅最后一个内建工具、且存在 MCP 工具时才追加）。
    if !request.tools.is_empty() {
        let tools: Vec<Value> = request
            .tools
            .iter()
            .enumerate()
            .map(|(index, t)| {
                let mut def = serde_json::Map::new();
                def.insert("name".into(), json!(t.name));
                def.insert("description".into(), json!(t.description));
                def.insert("input_schema".into(), t.parameters.clone());
                if request.tool_cache_breakpoint == Some(index) {
                    def.insert("cache_control".into(), ephemeral_cache_control());
                }
                Value::Object(def)
            })
            .collect();
        root.insert("tools".into(), Value::Array(tools));
    }
    Value::Object(root)
}

/// `system` 字段的 content block 数组（空 = 不发 `system` 字段）。
///
/// 分段视图（[`ChatRequest::system_segments`]）非空时逐段成块——
/// `cache_control=true` 的段末尾注入 `{"type":"ephemeral"}`（prompt caching
/// 断点 #1，静态前缀与动态后缀的分界）；空白段跳过（旧
/// `buildSystemPromptWithCacheControl` L306-311 已在装配侧过滤，此处等价兜底）。
/// 无分段视图时回落旧单块行为：整段一块 + `cache_control`（旧 L158-163；键集
/// 恒为 `type` / `text` / `cache_control` 三键——JSON 对象键序无协议语义，本
/// crate 的 `serde_json` 未启用 `preserve_order`，序列化即字典序）。
fn build_system_blocks(request: &ChatRequest) -> Vec<Value> {
    if !request.system_segments.is_empty() {
        return request
            .system_segments
            .iter()
            .filter(|segment| !segment.text.trim().is_empty())
            .map(|segment| {
                let mut block = serde_json::Map::new();
                block.insert("type".into(), json!("text"));
                block.insert("text".into(), json!(segment.text));
                if segment.cache_control {
                    block.insert("cache_control".into(), ephemeral_cache_control());
                }
                Value::Object(block)
            })
            .collect();
    }
    request
        .system_prompt
        .as_deref()
        .filter(|prompt| !prompt.trim().is_empty())
        .map(|prompt| {
            vec![json!({
                "type": "text",
                "text": prompt,
                "cache_control": ephemeral_cache_control(),
            })]
        })
        .unwrap_or_default()
}

/// 统一消息 → `Anthropic` messages 数组。
///
/// 规则（对照旧 `MessageParamConverter` 的 `Anthropic` 输出形状）：
/// - `System` 角色消息合并为 user 文本（system prompt 走独立字段，历史里的
///   system 消息不能出现在 `messages` 内——`Anthropic` 协议限制）；
/// - `User` → `{role:"user", content:"..."}`；
/// - `Assistant` 无工具调用 → `{role:"assistant", content:"..."}`；
/// - `Assistant` 携带 `tool_calls` → content 数组 `[text?, tool_use...]`
///   （`input` 为解析后的对象，解析失败退化为 `{}`）；
/// - 连续 `Tool` 结果 → **合并**为一条 `{role:"user", content:[tool_result...]}`。
fn convert_messages(messages: &[crate::provider::ChatMessage]) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::with_capacity(messages.len());
    let mut tool_results: Vec<Value> = Vec::new();
    for message in messages {
        if message.role == Role::Tool {
            let mut result = json!({
                "type": "tool_result",
                "tool_use_id": message.tool_call_id.clone().unwrap_or_default(),
                "content": message.content,
            });
            if message.tool_result_is_error() == Some(true) {
                result["is_error"] = Value::Bool(true);
            }
            tool_results.push(result);
            continue;
        }
        // 非 tool 消息前先冲刷已积累的 tool_result（合并成一条 user turn）。
        flush_tool_results(&mut tool_results, &mut out);
        match message.role {
            Role::Assistant if !message.tool_calls.is_empty() => {
                let mut blocks: Vec<Value> = Vec::with_capacity(message.tool_calls.len() + 1);
                if !message.content.is_empty() {
                    blocks.push(json!({ "type": "text", "text": message.content }));
                }
                for call in &message.tool_calls {
                    let input = serde_json::from_str::<Value>(&call.arguments)
                        .ok()
                        .filter(Value::is_object)
                        .unwrap_or_else(|| json!({}));
                    blocks.push(json!({
                        "type": "tool_use",
                        "id": call.id,
                        "name": call.name,
                        "input": input,
                    }));
                }
                out.push(json!({ "role": "assistant", "content": blocks }));
            }
            Role::Assistant => {
                out.push(json!({ "role": "assistant", "content": message.content }));
            }
            Role::User if !message.images.is_empty() => {
                let mut blocks = Vec::with_capacity(message.images.len() + 1);
                if !message.content.is_empty() {
                    blocks.push(json!({"type":"text", "text":message.content}));
                }
                blocks.extend(message.images.iter().filter_map(|image| {
                    // URL 图片直发 Anthropic `url` source；否则 base64 source；
                    // 两者皆无跳过（与 OpenAI 侧 `appendImageUrlPart` 同语义）。
                    if let Some(url) = image.url.as_deref().filter(|url| !url.trim().is_empty()) {
                        return Some(json!({
                            "type":"image",
                            "source": {"type":"url", "url": url}
                        }));
                    }
                    image.data.as_deref().map(|data| {
                        json!({
                            "type":"image",
                            "source": {"type":"base64", "media_type":image.media_type, "data":data}
                        })
                    })
                }));
                out.push(json!({"role":"user", "content":blocks}));
            }
            // system 历史与 user 同列（协议不允许 messages 内 system 角色）。
            Role::System | Role::User | Role::Tool => {
                out.push(json!({ "role": "user", "content": message.content }));
            }
        }
    }
    flush_tool_results(&mut tool_results, &mut out);
    out
}

/// 冲刷积累的 `tool_result` 块为一条 user 消息（空则无操作）。
fn flush_tool_results(tool_results: &mut Vec<Value>, out: &mut Vec<Value>) {
    if tool_results.is_empty() {
        return;
    }
    out.push(json!({ "role": "user", "content": std::mem::take(tool_results) }));
}

/// `Anthropic` `stop_reason` → [`FinishReason`]。
///
/// `Anthropic` 的取值域（`end_turn` / `max_tokens` / `tool_use` /
/// `stop_sequence`）本就是旧实现的**内部统一名**，故直接对位映射（不能复用
/// [`FinishReason::from_openai`]——后者会把 `end_turn` 落到 `Other`）。
fn finish_reason_from_anthropic(raw: &str) -> FinishReason {
    match raw {
        "end_turn" | "stop_sequence" => FinishReason::EndTurn,
        "refusal" => FinishReason::ContentFilter,
        "max_tokens" => FinishReason::MaxTokens,
        "tool_use" => FinishReason::ToolUse,
        other => FinishReason::Other(other.to_owned()),
    }
}

/// 将 `Anthropic` 原生 SSE 字节流转换为统一事件流（惰性求值）。
///
/// 收到完整消息或错误时终止。提前 EOF 视为中断，取消保持静默。
pub fn anthropic_event_stream<S>(
    byte_source: S,
    cancel: CancellationToken,
) -> impl Stream<Item = ProviderEvent> + Send + 'static
where
    S: Stream<Item = Result<Bytes, ProviderError>> + Send + 'static,
{
    struct AnthropicState<S> {
        source: Pin<Box<S>>,
        splitter: LineSplitter,
        pending: VecDeque<ProviderEvent>,
        parser: SseParser,
        cancel: CancellationToken,
        done: bool,
    }
    futures::stream::unfold(
        AnthropicState {
            source: Box::pin(byte_source),
            splitter: LineSplitter::default(),
            pending: VecDeque::new(),
            parser: SseParser::default(),
            cancel,
            done: false,
        },
        |mut st| async move {
            loop {
                if st.cancel.is_cancelled() {
                    st.done = true;
                    st.pending.clear();
                    return None;
                }
                if let Some(event) = st.pending.pop_front() {
                    return Some((event, st));
                }
                if st.done {
                    return None;
                }
                let next = {
                    let mut source = st.source.as_mut();
                    tokio::select! {
                        biased;
                        () = st.cancel.cancelled() => return None,
                        event = source.next() => event,
                    }
                };
                match next {
                    None => {
                        st.pending.push_back(ProviderEvent::Error {
                            error: incomplete_stream("message_stop missing"),
                        });
                        st.done = true;
                    }
                    Some(Ok(bytes)) => {
                        let (lines, failure) = match st.splitter.feed(&bytes) {
                            Ok(lines) => (lines, None),
                            Err(failure) => (failure.lines, Some(failure.error)),
                        };
                        for line in lines {
                            st.parser.feed_line(&line, &mut st.pending, &mut st.done);
                            if st.done {
                                break;
                            }
                        }
                        if !st.done
                            && let Some(error) = failure
                        {
                            st.pending.push_back(ProviderEvent::Error { error });
                            st.done = true;
                        }
                    }
                    Some(Err(error)) => {
                        let error = match error {
                            ProviderError::Network { message } => ProviderError::Stream {
                                code: "INTERRUPTED_ANTHROPIC_STREAM".into(),
                                message,
                            },
                            other => other,
                        };
                        st.pending.push_back(ProviderEvent::Error { error });
                        st.done = true;
                    }
                }
            }
        },
    )
}

fn incomplete_stream(message: &str) -> ProviderError {
    ProviderError::Stream {
        code: "INCOMPLETE_ANTHROPIC_STREAM".into(),
        message: message.into(),
    }
}

#[derive(Debug)]
enum ContentBlock {
    Text,
    Thinking,
    Tool(String),
    Static,
    Closed,
}

#[derive(Debug, Default)]
struct SseParser {
    pending_event_type: Option<String>,
    message_started: bool,
    blocks: BTreeMap<u64, ContentBlock>,
    tool_ids: HashSet<String>,
    stop_reason: Option<FinishReason>,
    input_tokens: Option<i64>,
    output_tokens: Option<i64>,
    output_updated: bool,
    cache_read_input_tokens: Option<i64>,
    cache_long_write_tokens: i64,
    cache_creation_input_tokens: i64,
}

impl SseParser {
    fn feed_line(&mut self, line: &str, pending: &mut VecDeque<ProviderEvent>, done: &mut bool) {
        if line.is_empty() {
            self.pending_event_type = None;
        } else if let Some(rest) = line.strip_prefix("event:") {
            self.pending_event_type = Some(rest.trim().to_owned());
        } else if let Some(data) = line.strip_prefix("data:") {
            match self.on_data(data, pending) {
                Ok(terminal) => *done = terminal,
                Err(error) => {
                    pending.push_back(ProviderEvent::Error { error });
                    *done = true;
                }
            }
        }
    }

    fn on_data(
        &mut self,
        data: &str,
        pending: &mut VecDeque<ProviderEvent>,
    ) -> Result<bool, ProviderError> {
        let event: Value =
            serde_json::from_str(data).map_err(|_| incomplete_stream("invalid Anthropic event"))?;
        let header = self.pending_event_type.as_deref();
        let kind = event["type"]
            .as_str()
            .or(header)
            .ok_or_else(|| incomplete_stream("missing event type"))?;
        let started = self.message_started || !self.blocks.is_empty() || self.stop_reason.is_some();
        if kind == "error" || header == Some("error") {
            if let Some(usage) = event.get("usage") {
                self.capture_usage(usage, pending, true);
            }
            return Err(parse_error_event(&event, started));
        }
        if header.is_some_and(|name| name != kind && name != "message") {
            return Err(incomplete_stream("conflicting event type"));
        }
        match kind {
            "message_start" => {
                if started {
                    return Err(incomplete_stream("unexpected message_start"));
                }
                self.message_started = true;
                if let Some(usage) = event.pointer("/message/usage") {
                    self.capture_usage(usage, pending, false);
                }
            }
            "content_block_start" | "content_block_delta" | "content_block_stop" => {
                if self.stop_reason.is_some() {
                    return Err(incomplete_stream("block after stop_reason"));
                }
                let index = event["index"]
                    .as_u64()
                    .ok_or_else(|| incomplete_stream("invalid block index"))?;
                if kind == "content_block_start" {
                    self.on_block_start(index, &event["content_block"], pending)?;
                } else {
                    let block = self
                        .blocks
                        .get_mut(&index)
                        .filter(|block| !matches!(block, ContentBlock::Closed))
                        .ok_or_else(|| incomplete_stream("unknown or closed content block"))?;
                    if kind == "content_block_stop" {
                        *block = ContentBlock::Closed;
                    } else {
                        Self::on_block_delta(block, &event["delta"], pending)?;
                    }
                }
            }
            "message_delta" => self.on_message_delta(&event, pending)?,
            "message_stop" => {
                let finish_reason = self
                    .stop_reason
                    .take()
                    .ok_or_else(|| incomplete_stream("stop_reason missing"))?;
                if self
                    .blocks
                    .values()
                    .any(|block| !matches!(block, ContentBlock::Closed))
                {
                    return Err(incomplete_stream("content_block_stop missing"));
                }
                finish_reason.validate_batch(!self.tool_ids.is_empty())?;
                pending.push_back(ProviderEvent::Finish {
                    finish_reason,
                    usage: self.usage_snapshot().filter(|_| self.output_updated),
                });
                return Ok(true);
            }
            _ => {}
        }
        Ok(false)
    }

    fn capture_usage(
        &mut self,
        usage: &Value,
        pending: &mut VecDeque<ProviderEvent>,
        terminal: bool,
    ) {
        self.input_tokens = usage
            .get("input_tokens")
            .and_then(Value::as_i64)
            .filter(|n| *n >= 0);
        self.cache_read_input_tokens = crate::usage::count(&usage["cache_read_input_tokens"]);
        self.cache_long_write_tokens =
            crate::usage::count(&usage["cache_creation"]["ephemeral_1h_input_tokens"]).unwrap_or(0);
        self.cache_creation_input_tokens =
            crate::usage::count(&usage["cache_creation_input_tokens"]).unwrap_or(0);
        self.output_tokens = usage
            .get("output_tokens")
            .and_then(Value::as_i64)
            .filter(|n| *n >= 0);
        if let Some(usage) = self.usage_snapshot() {
            pending.push_back(if terminal {
                ProviderEvent::UsageUpdate { usage }
            } else {
                ProviderEvent::PartialUsage { usage }
            });
        }
    }

    fn on_block_start(
        &mut self,
        index: u64,
        block: &Value,
        pending: &mut VecDeque<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        if self.blocks.contains_key(&index) {
            return Err(incomplete_stream("duplicate content block index"));
        }
        let block = match block["type"].as_str() {
            Some("text") => ContentBlock::Text,
            Some("thinking") => ContentBlock::Thinking,
            Some("tool_use") => {
                let id = required_string(&block["id"])?;
                let name = required_string(&block["name"])?;
                if id.trim().is_empty()
                    || name.trim().is_empty()
                    || !self.tool_ids.insert(id.to_owned())
                {
                    return Err(incomplete_stream("invalid tool identity"));
                }
                // Native streaming starts with an empty object. Do not silently
                // replace a gateway's fully supplied input with an empty draft.
                let input = match block.get("input") {
                    None => None,
                    Some(Value::Object(fields)) => (!fields.is_empty()).then_some(&block["input"]),
                    _ => return Err(incomplete_stream("invalid tool input")),
                };
                pending.push_back(ProviderEvent::ToolUseStart {
                    id: id.into(),
                    name: name.into(),
                });
                if let Some(input) = input {
                    pending.push_back(ProviderEvent::ToolInputDelta {
                        id: id.into(),
                        delta: input.to_string(),
                    });
                    ContentBlock::Static
                } else {
                    ContentBlock::Tool(id.into())
                }
            }
            Some(_) => ContentBlock::Static,
            None => return Err(incomplete_stream("missing content block type")),
        };
        self.blocks.insert(index, block);
        Ok(())
    }

    fn on_block_delta(
        block: &ContentBlock,
        delta: &Value,
        pending: &mut VecDeque<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        let event = match (block, required_string(&delta["type"])?) {
            (ContentBlock::Text, "text_delta") => ProviderEvent::TextDelta {
                text: required_string(&delta["text"])?.into(),
            },
            (ContentBlock::Thinking, "thinking_delta") => ProviderEvent::ThinkingDelta {
                thinking: required_string(&delta["thinking"])?.into(),
            },
            (ContentBlock::Tool(id), "input_json_delta") => ProviderEvent::ToolInputDelta {
                id: id.clone(),
                delta: required_string(&delta["partial_json"])?.into(),
            },
            (ContentBlock::Tool(_), _)
            | (_, "input_json_delta" | "text_delta" | "thinking_delta") => {
                return Err(incomplete_stream("delta does not match content block"));
            }
            // Signatures, citations and future non-tool metadata do not produce content.
            _ => return Ok(()),
        };
        pending.push_back(event);
        Ok(())
    }

    fn on_message_delta(
        &mut self,
        event: &Value,
        pending: &mut VecDeque<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        if let Some(output_tokens) = crate::usage::count(&event["usage"]["output_tokens"]) {
            self.output_tokens = Some(output_tokens);
            self.output_updated = true;
        }
        if let Some(usage) = self.usage_snapshot() {
            let final_counts = self.output_updated
                && (event
                    .pointer("/delta/stop_reason")
                    .is_some_and(Value::is_string)
                    || self.stop_reason.is_some());
            pending.push_back(if final_counts {
                ProviderEvent::UsageUpdate { usage }
            } else {
                ProviderEvent::PartialUsage { usage }
            });
        }
        if let Some(reason) = event.pointer("/delta/stop_reason").filter(|v| !v.is_null()) {
            let raw = required_string(reason)?;
            if raw.trim().is_empty() || self.stop_reason.is_some() {
                return Err(incomplete_stream("invalid stop_reason"));
            }
            self.stop_reason = Some(finish_reason_from_anthropic(raw));
        }
        Ok(())
    }

    fn usage_snapshot(&self) -> Option<Usage> {
        let cached = self.cache_read_input_tokens.unwrap_or(0);
        let input_tokens = self
            .input_tokens?
            .checked_add(cached)?
            .checked_add(self.cache_creation_input_tokens)?;
        let output_tokens = self.output_tokens?;
        input_tokens.checked_add(output_tokens)?;
        Some(Usage {
            input_tokens,
            output_tokens,
            cache_read_input_tokens: cached,
            cache_read_reported: self.cache_read_input_tokens.is_some(),
            cache_creation_input_tokens: self.cache_creation_input_tokens,
            cache_long_write_tokens: self.cache_long_write_tokens,
        })
    }
}

fn parse_error_event(parsed: &Value, started: bool) -> ProviderError {
    let error_type = parsed
        .pointer("/error/type")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let message = parsed
        .pointer("/error/message")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let status = match error_type {
        "overloaded_error" => 529,
        "rate_limit_error" => 429,
        _ => 400,
    };
    ProviderError::Http {
        status,
        message,
        retry_after_ms: None,
        retryable: !started && matches!(status, 429 | 529),
    }
}

fn required_string(value: &Value) -> Result<&str, ProviderError> {
    value
        .as_str()
        .ok_or_else(|| incomplete_stream("invalid Anthropic string field"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{SystemPrompt, SystemPromptSegment, ToolOrigin};
    use crate::provider::{ChatMessage, ToolCallRequest, ToolSpec};
    use crate::secret::ApiKey;

    /// 最小工具定义（断点测试只关心定义序与标记落点）。
    fn tool_spec(name: &str) -> ToolSpec {
        ToolSpec {
            name: name.to_owned(),
            description: format!("{name} description"),
            parameters: json!({ "type": "object" }),
        }
    }

    fn config() -> ProviderConfig {
        ProviderConfig::new(
            "anthropic",
            "https://api.anthropic.com/",
            ApiKey::new("sk-ant-secret"),
            "claude-sonnet-4-6",
            vec!["claude-sonnet-4-6".into()],
        )
        .with_protocol(crate::config::ProviderProtocol::AnthropicNative)
    }

    #[test]
    fn custom_native_adapter_cannot_inherit_effort_from_a_model_name() {
        let config = ProviderConfig::new(
            "custom",
            "https://example.invalid/",
            ApiKey::new("test-key"),
            "deepseek-flash",
            vec!["deepseek-flash".into()],
        )
        .with_protocol(crate::config::ProviderProtocol::AnthropicNative);
        let provider = AnthropicProvider::new(config).unwrap();
        let mut request = ChatRequest::new("deepseek-flash");
        request.thinking = crate::ThinkingMode::Adaptive;
        assert!(provider.validate_request_options(&request).is_ok());
        request.reasoning_effort = Some(crate::ReasoningEffort::Max);
        assert!(provider.validate_request_options(&request).is_err());
    }

    /// 逐行喂入 fixture（模拟真实 SSE：`event:` + `data:` 两行 + 空行）。
    fn parse_lines(fixture: &str) -> (Vec<ProviderEvent>, bool) {
        let mut parser = SseParser::default();
        let mut pending = VecDeque::new();
        let mut done = false;
        for line in fixture.split('\n') {
            parser.feed_line(line, &mut pending, &mut done);
            if done {
                break;
            }
        }
        (pending.into_iter().collect(), done)
    }

    #[test]
    fn messages_url_trims_trailing_slash() {
        assert_eq!(
            messages_url("https://api.anthropic.com/"),
            "https://api.anthropic.com/v1/messages"
        );
        assert_eq!(
            messages_url("https://gw.internal"),
            "https://gw.internal/v1/messages"
        );
    }

    /// 认证头形态：`x-api-key` + `anthropic-version`（不是 `Bearer`）。
    #[test]
    fn signed_request_carries_anthropic_headers() {
        let client = shared_http_client().unwrap();
        let key = ApiKey::new("sk-ant-secret");
        let request = build_signed_request(
            &client,
            &messages_url("https://api.anthropic.com"),
            &key,
            &json!({"model": "claude-sonnet-4-6"}),
        )
        .expect("request builds");
        assert_eq!(
            request.url().as_str(),
            "https://api.anthropic.com/v1/messages"
        );
        assert_eq!(
            request.headers().get("anthropic-version").unwrap(),
            ANTHROPIC_VERSION
        );
        assert_eq!(request.headers().get("x-api-key").unwrap(), "sk-ant-secret");
        assert!(
            request
                .headers()
                .get(reqwest::header::AUTHORIZATION)
                .is_none(),
            "anthropic native uses x-api-key, never Bearer"
        );
    }

    #[test]
    fn request_body_matches_legacy_shape() {
        let request = ChatRequest::new("claude-sonnet-4-6")
            .with_system_prompt(Some("be terse".into()))
            .with_message(ChatMessage::user("hello"))
            .with_max_tokens(4096);
        let body = build_request_body(&request);
        assert_eq!(body["model"], "claude-sonnet-4-6");
        assert_eq!(body["max_tokens"], 4096);
        assert_eq!(body["stream"], true);
        // system 独立字段 + cache_control ephemeral。
        assert_eq!(body["system"][0]["type"], "text");
        assert_eq!(body["system"][0]["text"], "be terse");
        assert_eq!(body["system"][0]["cache_control"]["type"], "ephemeral");
        assert_eq!(body["messages"][0]["role"], "user");
        assert_eq!(body["messages"][0]["content"], "hello");
        // thinking 关闭 → temperature 1.0，且不带 thinking。
        assert_eq!(body["temperature"], 1.0);
        assert!(body.get("thinking").is_none());
        assert!(body.get("tools").is_none(), "empty tools are not sent");
    }

    #[test]
    fn thinking_modes_map_to_legacy_branches() {
        let enabled = build_request_body(
            &ChatRequest::new("claude-sonnet-4-6")
                .with_max_tokens(8192)
                .with_thinking(ThinkingMode::Enabled),
        );
        assert_eq!(enabled["thinking"]["type"], "enabled");
        // budget = min(max_tokens - 1, 10000)。
        assert_eq!(enabled["thinking"]["budget_tokens"], 8191);
        assert!(enabled.get("temperature").is_none());

        let big = build_request_body(
            &ChatRequest::new("claude-sonnet-4-6")
                .with_max_tokens(64_000)
                .with_thinking(ThinkingMode::Enabled),
        );
        assert_eq!(big["thinking"]["budget_tokens"], 10_000);

        let adaptive = build_request_body(
            &ChatRequest::new("claude-sonnet-4-6").with_thinking(ThinkingMode::Adaptive),
        );
        assert_eq!(adaptive["thinking"]["type"], "adaptive");
        assert!(adaptive.get("temperature").is_none());
    }

    #[test]
    fn tools_use_input_schema_key() {
        let body =
            build_request_body(
                &ChatRequest::new("claude-sonnet-4-6").with_tools(vec![ToolSpec {
                    name: "read_file".into(),
                    description: "read a file".into(),
                    parameters: json!({"type": "object"}),
                }]),
            );
        assert_eq!(body["tools"][0]["name"], "read_file");
        assert_eq!(body["tools"][0]["description"], "read a file");
        assert_eq!(body["tools"][0]["input_schema"]["type"], "object");
        assert!(
            body["tools"][0].get("parameters").is_none(),
            "anthropic uses input_schema, not parameters"
        );
    }

    /// 断点 #1：分段视图逐段成块，`cache_control` 只落在静态前缀段末尾。
    #[test]
    fn system_segments_place_cache_control_at_static_boundary() {
        let request = ChatRequest::new("claude-sonnet-4-6")
            .with_system(SystemPrompt::segmented("static core", "session state"));
        let body = build_request_body(&request);
        let blocks = body["system"].as_array().expect("system is a block array");
        assert_eq!(blocks.len(), 2, "静态前缀 + 动态后缀各一块");
        assert_eq!(blocks[0]["type"], "text");
        assert_eq!(blocks[0]["text"], "static core");
        assert_eq!(blocks[0]["cache_control"]["type"], "ephemeral");
        assert_eq!(blocks[1]["type"], "text");
        assert_eq!(blocks[1]["text"], "session state");
        assert!(
            blocks[1].get("cache_control").is_none(),
            "动态后缀不得打断点"
        );
    }

    /// 无分段视图 → 逐字段等价旧单块行为（整段一块 + `cache_control` 三键）。
    #[test]
    fn plain_system_prompt_keeps_legacy_single_block() {
        let body = build_request_body(
            &ChatRequest::new("claude-sonnet-4-6").with_system_prompt(Some("be terse".into())),
        );
        let blocks = body["system"].as_array().expect("system is a block array");
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0]["cache_control"]["type"], "ephemeral");
        // 键集恒为三键（键序无协议语义，见 build_system_blocks 文档）。
        let block = blocks[0].as_object().expect("block is an object");
        assert_eq!(block.len(), 3);
        assert_eq!(block["type"], "text");
        assert_eq!(block["text"], "be terse");
    }

    /// 空白段不成块；全空白分段 → 不发 `system` 字段（旧 isBlank 判定）。
    #[test]
    fn blank_system_segments_are_dropped() {
        let body = build_request_body(&ChatRequest::new("claude-sonnet-4-6").with_system(
            SystemPrompt::new(vec![
                SystemPromptSegment::cached("static core"),
                SystemPromptSegment::dynamic("  \n "),
            ]),
        ));
        let blocks = body["system"].as_array().expect("system is a block array");
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0]["cache_control"]["type"], "ephemeral");

        let empty = build_request_body(
            &ChatRequest::new("claude-sonnet-4-6")
                .with_system(SystemPrompt::new(vec![SystemPromptSegment::dynamic("   ")])),
        );
        assert!(empty.get("system").is_none(), "全空白分段不发 system 字段");
    }

    /// 断点 #2：`cache_control` 落在最后一个内建工具定义上（存在 MCP 工具时）。
    #[test]
    fn tool_cache_breakpoint_marks_last_builtin_definition() {
        let request = ChatRequest::new("claude-sonnet-4-6")
            .with_tools(vec![
                tool_spec("read_file"),
                tool_spec("write_file"),
                tool_spec("mcp__srv__query"),
            ])
            .with_tool_origins(&[ToolOrigin::BuiltIn, ToolOrigin::BuiltIn, ToolOrigin::Mcp]);
        let body = build_request_body(&request);
        let tools = body["tools"].as_array().expect("tools array");
        assert_eq!(tools.len(), 3);
        assert!(tools[0].get("cache_control").is_none());
        assert_eq!(tools[1]["cache_control"]["type"], "ephemeral");
        assert!(
            tools[2].get("cache_control").is_none(),
            "MCP 工具位于断点之后"
        );
        // 断点只**追加**键，旧 toToolDefinition 的三键原样保留。
        let marked = tools[1].as_object().expect("definition is an object");
        assert_eq!(marked.len(), 4);
        assert_eq!(marked["name"], "write_file");
        assert_eq!(marked["description"], "write_file description");
        assert_eq!(marked["input_schema"]["type"], "object");

        // 无 MCP 工具 → 全程无断点（旧 hasMcpTools 条件）。
        let built_in_only = build_request_body(
            &ChatRequest::new("claude-sonnet-4-6")
                .with_tools(vec![tool_spec("read_file")])
                .with_tool_origins(&[ToolOrigin::BuiltIn]),
        );
        assert!(built_in_only["tools"][0].get("cache_control").is_none());

        // 越界下标不注入（防御：折算后工具集被裁剪的场景）。
        let out_of_range = build_request_body(
            &ChatRequest::new("claude-sonnet-4-6")
                .with_tools(vec![tool_spec("read_file")])
                .with_tool_cache_breakpoint(Some(7)),
        );
        assert!(out_of_range["tools"][0].get("cache_control").is_none());
    }

    /// 双断点相互独立：任一侧开启不影响另一侧。
    #[test]
    fn cache_breakpoints_are_independently_controllable() {
        // 仅系统提示断点（工具无标记）。
        let system_only = build_request_body(
            &ChatRequest::new("claude-sonnet-4-6")
                .with_system(SystemPrompt::segmented("static core", "session state"))
                .with_tools(vec![tool_spec("read_file")]),
        );
        assert_eq!(
            system_only["system"][0]["cache_control"]["type"],
            "ephemeral"
        );
        assert!(system_only["tools"][0].get("cache_control").is_none());

        // 仅工具断点（系统提示走单块旧行为）。
        let tools_only = build_request_body(
            &ChatRequest::new("claude-sonnet-4-6")
                .with_system_prompt(Some("be terse".into()))
                .with_tools(vec![tool_spec("read_file"), tool_spec("mcp__srv__query")])
                .with_tool_origins(&[ToolOrigin::BuiltIn, ToolOrigin::Mcp]),
        );
        assert_eq!(tools_only["system"].as_array().expect("system").len(), 1);
        assert_eq!(tools_only["tools"][0]["cache_control"]["type"], "ephemeral");
        assert!(tools_only["tools"][1].get("cache_control").is_none());

        // 双断点齐发。
        let both = build_request_body(
            &ChatRequest::new("claude-sonnet-4-6")
                .with_system(SystemPrompt::segmented("static core", "session state"))
                .with_tools(vec![tool_spec("read_file"), tool_spec("mcp__srv__query")])
                .with_tool_origins(&[ToolOrigin::BuiltIn, ToolOrigin::Mcp]),
        );
        assert_eq!(both["system"][0]["cache_control"]["type"], "ephemeral");
        assert!(both["system"][1].get("cache_control").is_none());
        assert_eq!(both["tools"][0]["cache_control"]["type"], "ephemeral");
        assert!(both["tools"][1].get("cache_control").is_none());

        // 皆不开启：单块 system（旧行为）+ 工具无标记。
        let neither = build_request_body(
            &ChatRequest::new("claude-sonnet-4-6")
                .with_system_prompt(Some("be terse".into()))
                .with_tools(vec![tool_spec("read_file")]),
        );
        assert_eq!(neither["system"].as_array().expect("system").len(), 1);
        assert!(neither["tools"][0].get("cache_control").is_none());
    }

    /// 多轮工具历史：assistant `tool_use` 块 + 连续 `tool_result` 合并为一条 user。
    #[test]
    fn tool_history_converts_to_anthropic_blocks() {
        let request = ChatRequest::new("claude-sonnet-4-6")
            .with_message(ChatMessage::user("list files"))
            .with_message(ChatMessage::assistant_tool_calls(
                "working",
                vec![
                    ToolCallRequest {
                        id: "call_1".into(),
                        name: "ls".into(),
                        arguments: r#"{"path":"."}"#.into(),
                    },
                    ToolCallRequest {
                        id: "call_2".into(),
                        name: "pwd".into(),
                        arguments: "not-json".into(),
                    },
                ],
            ))
            .with_message(ChatMessage::tool_result("call_1", "a.txt", false))
            .with_message(ChatMessage::tool_result("call_2", "unavailable", true));
        let body = build_request_body(&request);
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 3, "user / assistant / merged tool results");
        assert_eq!(messages[1]["role"], "assistant");
        assert_eq!(messages[1]["content"][0]["type"], "text");
        assert_eq!(messages[1]["content"][1]["type"], "tool_use");
        assert_eq!(messages[1]["content"][1]["id"], "call_1");
        assert_eq!(messages[1]["content"][1]["input"]["path"], ".");
        // 非法 arguments 退化为空对象（不丢弃该 tool_use 块）。
        assert_eq!(messages[1]["content"][2]["input"], json!({}));
        // 连续 tool 结果合并成一条 user turn（Anthropic 协议要求）。
        assert_eq!(messages[2]["role"], "user");
        let results = messages[2]["content"].as_array().unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0]["type"], "tool_result");
        assert_eq!(results[0]["tool_use_id"], "call_1");
        assert!(results[0].get("is_error").is_none());
        assert_eq!(results[1]["tool_use_id"], "call_2");
        assert_eq!(results[1]["content"], "unavailable");
        assert_eq!(results[1]["is_error"], true);
    }

    /// 判据主测：mock SSE 流覆盖 thinking + text + `tool_use` 三种 block 类型。
    #[test]
    fn sse_stream_covers_thinking_text_and_tool_use_blocks() {
        let fixture = concat!(
            "event: message_start\n",
            r#"data: {"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":42,"cache_read_input_tokens":7,"cache_creation_input_tokens":3}}}"#,
            "\n\n",
            "event: content_block_start\n",
            r#"data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking"}}"#,
            "\n\n",
            "event: content_block_delta\n",
            r#"data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"weighing"}}"#,
            "\n\n",
            "event: content_block_stop\n",
            r#"data: {"type":"content_block_stop","index":0}"#,
            "\n\n",
            "event: content_block_start\n",
            r#"data: {"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}"#,
            "\n\n",
            "event: content_block_delta\n",
            r#"data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Hello"}}"#,
            "\n\n",
            "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
            "event: content_block_start\n",
            r#"data: {"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_9","name":"read_file"}}"#,
            "\n\n",
            "event: content_block_delta\n",
            r#"data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"path\""}}"#,
            "\n\n",
            "event: content_block_delta\n",
            r#"data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":":\"a.txt\"}"}}"#,
            "\n\n",
            "data: {\"type\":\"content_block_stop\",\"index\":2}\n\n",
            "event: message_delta\n",
            r#"data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":25}}"#,
            "\n\n",
            "event: message_stop\n",
            r#"data: {"type":"message_stop"}"#,
            "\n\n",
        );
        let (events, done) = parse_lines(fixture);
        assert!(done, "message_stop terminates the stream");
        let final_usage = Usage {
            input_tokens: 52,
            output_tokens: 25,
            cache_read_input_tokens: 7,
            cache_creation_input_tokens: 3,
            cache_read_reported: true,
            cache_long_write_tokens: 0,
        };
        assert_eq!(
            events,
            vec![
                ProviderEvent::ThinkingDelta {
                    thinking: "weighing".into()
                },
                ProviderEvent::TextDelta {
                    text: "Hello".into()
                },
                ProviderEvent::ToolUseStart {
                    id: "toolu_9".into(),
                    name: "read_file".into()
                },
                ProviderEvent::ToolInputDelta {
                    id: "toolu_9".into(),
                    delta: "{\"path\"".into()
                },
                ProviderEvent::ToolInputDelta {
                    id: "toolu_9".into(),
                    delta: ":\"a.txt\"}".into()
                },
                ProviderEvent::UsageUpdate { usage: final_usage },
                ProviderEvent::Finish {
                    finish_reason: FinishReason::ToolUse,
                    usage: Some(final_usage),
                },
            ]
        );
    }

    /// `message_delta` 无 `stop_reason` → usage-only（旧 `MessageDelta(usage, null)`）。
    #[test]
    fn message_delta_without_stop_reason_is_usage_only() {
        let fixture = concat!(
            "event: message_start\n",
            r#"data: {"type":"message_start","message":{"usage":{"input_tokens":0}}}"#,
            "\n\n",
            "event: message_delta\n",
            r#"data: {"type":"message_delta","delta":{"stop_reason":null},"usage":{"output_tokens":11}}"#,
            "\n\n",
        );
        let (events, done) = parse_lines(fixture);
        assert!(!done);
        assert_eq!(
            events,
            vec![ProviderEvent::PartialUsage {
                usage: Usage {
                    input_tokens: 0,
                    output_tokens: 11,
                    cache_read_input_tokens: 0,
                    cache_creation_input_tokens: 0,
                    ..Usage::default()
                }
            }]
        );
    }

    #[test]
    fn reported_start_usage_survives_null_deltas_and_transport_failure() {
        let start = "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":10,\"output_tokens\":0}}}\n\n";
        let (initial, done) = parse_lines(start);
        assert!(!done);
        assert!(
            matches!(initial.as_slice(), [ProviderEvent::PartialUsage { usage }] if usage.input_tokens == 10 && usage.output_tokens == 0)
        );
        let (events, _) = parse_lines(&format!(
            "{start}data: {{\"type\":\"message_delta\",\"delta\":{{}},\"usage\":{{\"output_tokens\":5}}}}\n\ndata: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"end_turn\"}},\"usage\":null}}\n\ndata: {{\"type\":\"message_stop\"}}\n\n"
        ));
        assert!(
            matches!(events.last(), Some(ProviderEvent::Finish { usage: Some(usage), .. }) if usage.input_tokens == 10 && usage.output_tokens == 5)
        );
        let (failed, _) = parse_lines(&format!(
            "{start}event: error\ndata: {{\"error\":{{\"type\":\"api_error\",\"message\":\"failed\"}}}}\n\n"
        ));
        assert!(matches!(
            failed.as_slice(),
            [
                ProviderEvent::PartialUsage { .. },
                ProviderEvent::Error { .. }
            ]
        ));
    }

    #[test]
    fn error_with_final_usage_keeps_the_reported_counts() {
        let (events, done) = parse_lines(
            r#"data: {"type":"error","error":{"type":"api_error"},"usage":{"input_tokens":10,"cache_read_input_tokens":5,"output_tokens":2}}

"#,
        );
        assert!(done);
        assert!(matches!(events.as_slice(), [
            ProviderEvent::UsageUpdate { usage }, ProviderEvent::Error { .. }
        ] if (usage.input_tokens,usage.output_tokens)==(15,2)));
    }

    /// `stop_reason` 全域映射（`Anthropic` 值即内部统一名）。
    #[test]
    fn stop_reason_maps_to_unified_domain() {
        for (raw, expected) in [
            ("end_turn", FinishReason::EndTurn),
            ("max_tokens", FinishReason::MaxTokens),
            ("tool_use", FinishReason::ToolUse),
            ("stop_sequence", FinishReason::EndTurn),
        ] {
            assert_eq!(finish_reason_from_anthropic(raw), expected);
        }
    }

    /// `event: error` → 合成状态码 + 可重试分类（旧 `retryable` 判定逐值等价）。
    #[test]
    fn error_event_maps_retryable_types_and_terminates() {
        for (error_type, status, retryable) in [
            ("overloaded_error", 529_u16, true),
            ("rate_limit_error", 429, true),
            ("invalid_request_error", 400, false),
        ] {
            let fixture = format!(
                "event: error\ndata: {{\"type\":\"error\",\"error\":{{\"type\":\"{error_type}\",\"message\":\"boom\"}}}}\n\n"
            );
            let (events, done) = parse_lines(&fixture);
            assert!(done, "{error_type} must terminate the stream");
            match events.as_slice() {
                [ProviderEvent::Error { error }] => {
                    assert_eq!(
                        *error,
                        ProviderError::Http {
                            status,
                            message: "boom".into(),
                            retry_after_ms: None,
                            retryable,
                        }
                    );
                    assert_eq!(error.is_retryable(), retryable);
                }
                other => panic!("expected single error event, got {other:?}"),
            }
        }
    }

    #[test]
    fn malformed_frames_and_orphan_arguments_interrupt_the_message() {
        for data in [
            "{not json",
            r#"{"type":"content_block_delta","index":3,"delta":{"type":"input_json_delta","partial_json":"{}"}}"#,
        ] {
            let (events, done) =
                parse_lines(&format!("event: content_block_delta\ndata: {data}\n\n"));
            assert!(done);
            assert!(matches!(events.as_slice(), [ProviderEvent::Error { error }]
                if error.diagnostic_code() == "MODEL_RESPONSE_INTERRUPTED" && !error.is_retryable()));
        }
    }

    /// HTTP 错误可重试域：429 / 503 / 529 可重试，500 / 502 / 4xx 致命（旧 L198）。
    #[test]
    fn http_error_retryable_domain_is_narrower_than_openai() {
        for status in [429_u16, 503, 529] {
            assert!(
                map_anthropic_http(status, "", None).is_retryable(),
                "status {status} must be retryable"
            );
        }
        for status in [400_u16, 401, 404, 500, 502] {
            assert!(
                !map_anthropic_http(status, "", None).is_retryable(),
                "status {status} must be fatal"
            );
        }
        // 消息取响应体 error.message；429 的 Retry-After 数字秒转毫秒。
        let err = map_anthropic_http(
            429,
            r#"{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}"#,
            Some("2"),
        );
        assert_eq!(
            err,
            ProviderError::Http {
                status: 429,
                message: "slow down".into(),
                retry_after_ms: Some(2000),
                retryable: true,
            }
        );
    }

    /// 未配密钥 → 建立期 `Config` 错误（不发网络）；provider 名取配置名。
    #[test]
    fn missing_api_key_fails_at_setup() {
        let provider = AnthropicProvider::new(config()).unwrap();
        assert_eq!(provider.provider_name(), "anthropic");
        let keyless = ProviderConfig::new(
            "anthropic",
            "https://api.anthropic.com",
            ApiKey::new(""),
            "claude-sonnet-4-6",
            vec![],
        );
        let provider = AnthropicProvider::new(keyless).unwrap();
        let outcome = provider.chat_stream(
            ChatRequest::new("claude-sonnet-4-6"),
            CancellationToken::new(),
        );
        let Err(error) = outcome else {
            panic!("keyless provider must fail at setup");
        };
        assert!(matches!(error, ProviderError::Config { .. }));
    }

    /// 密钥不进入 Debug / 错误消息（脱敏不变量）。
    #[test]
    fn provider_debug_never_leaks_api_key() {
        let provider = AnthropicProvider::new(config()).unwrap();
        assert!(!format!("{provider:?}").contains("sk-ant-secret"));
    }

    /// 端到端流装配：mock 字节源 → 事件序列（惰性 + 取消静默终止）。
    #[tokio::test]
    async fn event_stream_consumes_chunked_bytes_and_respects_cancel() {
        let chunks = vec![
            Ok(Bytes::from_static(b"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\"}}\n\n")),
            Ok(Bytes::from_static(b"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n")),
            Ok(Bytes::from_static(b"data: {\"type\":\"content_block_stop\",\"index\":0}\n\n")),
            Ok(Bytes::from_static(b"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n")),
            Ok(Bytes::from_static(b"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")),
        ];
        let source = futures::stream::iter(chunks);
        let events: Vec<ProviderEvent> = anthropic_event_stream(source, CancellationToken::new())
            .collect()
            .await;
        assert_eq!(
            events,
            vec![
                ProviderEvent::TextDelta { text: "hi".into() },
                ProviderEvent::Finish {
                    finish_reason: FinishReason::EndTurn,
                    usage: None,
                },
            ]
        );

        // 已取消 token：静默终止，绝不产出 Finish。
        let cancel = CancellationToken::new();
        cancel.cancel();
        let source = futures::stream::iter(vec![Ok(Bytes::from_static(
            b"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
        ))]);
        let events: Vec<ProviderEvent> = anthropic_event_stream(source, cancel).collect().await;
        assert!(events.is_empty(), "cancelled stream must be silent");
    }

    #[test]
    fn anthropic_messages_serialize_validated_user_images_as_base64_blocks() {
        let messages = convert_messages(&[ChatMessage::user_with_images(
            "inspect",
            vec![crate::ImageSource {
                media_type: "image/png".into(),
                data: Some("aGVsbG8=".into()),
                url: None,
            }],
        )]);
        assert_eq!(messages[0]["content"][0]["type"], "text");
        assert_eq!(messages[0]["content"][1]["type"], "image");
        assert_eq!(messages[0]["content"][1]["source"]["type"], "base64");
        assert_eq!(
            messages[0]["content"][1]["source"]["media_type"],
            "image/png"
        );
    }

    #[test]
    fn anthropic_messages_serialize_url_images_as_url_source() {
        let messages = convert_messages(&[ChatMessage::user_with_images(
            "inspect",
            vec![crate::ImageSource {
                media_type: "image/png".into(),
                data: None,
                url: Some(
                    "https://bkt.oss.example.com/zhikuncode-artifacts/clipboard/a.png".into(),
                ),
            }],
        )]);
        assert_eq!(messages[0]["content"][1]["type"], "image");
        assert_eq!(messages[0]["content"][1]["source"]["type"], "url");
        assert_eq!(
            messages[0]["content"][1]["source"]["url"],
            "https://bkt.oss.example.com/zhikuncode-artifacts/clipboard/a.png"
        );
        assert!(messages[0]["content"][1]["source"].get("data").is_none());
    }
    #[test]
    fn explicit_stop_sequences_use_native_field_and_preserve_bytes() {
        let mut request = ChatRequest::new("claude-sonnet-4-20250514");
        assert!(build_request_body(&request).get("stop_sequences").is_none());
        request.stop_sequences = vec!["\n END ".into()];
        crate::validate_request_options(&request, "anthropic").unwrap();
        let body = build_request_body(&request);
        assert_eq!(body["stop_sequences"], json!(["\n END "]));
        assert!(body.get("stop").is_none());
    }
}
