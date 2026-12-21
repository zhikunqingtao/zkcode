//! Opt-in, bounded Kimi K3.1 Pro Highspeed checks through the production Rust adapter.
//!
//! Run with `python3 scripts/parity/run-kimi-k31-smoke.py --env-file /path/to/.env`.
//! Pass `--variant pro` to check the earlier Pro IDs explicitly.
//! Only synthetic prompts/images are sent. Missing credentials fail explicit runs;
//! ordinary `cargo test` ignores all six network tests. Each request is limited to
//! 2048 output tokens and 90 seconds, with no retries or provider fallback.

use std::time::{Duration, Instant};

use base64::Engine as _;
use futures::StreamExt as _;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use zk_llm::{
    ApiKey, ChatMessage, ChatProvider, ChatRequest, FinishReason, ImageSource,
    OpenAiCompatProvider, ProviderConfig, ProviderError, ProviderEvent, ToolCallRequest, ToolSpec,
};
use zk_protocol::model::Usage;

#[derive(Clone, Copy)]
struct Route {
    provider: &'static str,
    endpoint: &'static str,
    model: &'static str,
    key_env: &'static str,
}

const MOONSHOT: Route = Route {
    provider: "moonshot",
    endpoint: zk_llm::config::MOONSHOT_BASE_URL,
    model: "kimi-k3.1-pro-highspeed",
    key_env: "LLM_PROVIDER_MOONSHOT_API_KEY",
};
const KIMI_CODE: Route = Route {
    provider: "kimi-code",
    endpoint: zk_llm::config::KIMI_CODE_BASE_URL,
    model: "k3.1-pro-highspeed",
    key_env: "LLM_PROVIDER_KIMI_CODE_API_KEY",
};

impl Route {
    fn selected(self) -> Self {
        let model = match std::env::var("ZK_KIMI_K31_VARIANT").as_deref() {
            Ok("highspeed") | Err(std::env::VarError::NotPresent) => self.model,
            Ok("pro") if self.provider == "moonshot" => "kimi-k3.1-pro",
            Ok("pro") if self.provider == "kimi-code" => "k3.1-pro",
            _ => panic!("expected ZK_KIMI_K31_VARIANT=highspeed or pro"),
        };
        Self { model, ..self }
    }

    fn client(self) -> OpenAiCompatProvider {
        let key = std::env::var(self.key_env)
            .ok()
            .filter(|key| !key.trim().is_empty())
            .unwrap_or_else(|| {
                panic!(
                    "{}: required credential {} is missing",
                    self.provider, self.key_env
                )
            });
        assert!(!key.contains(','), "use exactly one key per tested route");
        OpenAiCompatProvider::new(ProviderConfig::new(
            self.provider,
            self.endpoint,
            ApiKey::new(key),
            self.model,
            vec![self.model.into()],
        ))
        .expect("valid official provider configuration")
    }

    fn request(self) -> ChatRequest {
        // Leave thinking/reasoning_effort at application defaults. K3.1 must
        // still stream reasoning, because it is always on with default max effort.
        ChatRequest::new(self.model).with_max_tokens(2048)
    }
}

#[derive(Default)]
struct Response {
    text: String,
    thinking: String,
    text_deltas: usize,
    thinking_deltas: usize,
    calls: Vec<ToolCallRequest>,
    finish: Option<FinishReason>,
    usage: Option<Usage>,
}

// Never echo provider error bodies: an upstream error could reflect credentials.
fn fail_provider(route: Route, stage: &str, error: &ProviderError) -> ! {
    match error {
        ProviderError::Http { status, .. } => {
            panic!("{} {stage}: HTTP {status}", route.provider)
        }
        _ => panic!(
            "{} {stage}: {} (retryable={})",
            route.provider,
            error.diagnostic_code(),
            error.is_retryable()
        ),
    }
}

async fn collect(
    route: Route,
    provider: &OpenAiCompatProvider,
    stage: &str,
    request: ChatRequest,
    expected_finish: FinishReason,
) -> Response {
    let started = Instant::now();
    let cancel = CancellationToken::new();
    let mut stream = provider
        .chat_stream(request, cancel.clone())
        .unwrap_or_else(|error| fail_provider(route, stage, &error));
    let result = tokio::time::timeout(Duration::from_secs(90), async {
        let mut response = Response::default();
        // Consume the whole stream: authoritative usage can follow Finish.
        while let Some(event) = stream.next().await {
            match event {
                ProviderEvent::TextDelta { text } => {
                    response.text.push_str(&text);
                    response.text_deltas += 1;
                }
                ProviderEvent::ThinkingDelta { thinking } => {
                    response.thinking.push_str(&thinking);
                    response.thinking_deltas += 1;
                }
                ProviderEvent::ToolUseStart { id, name } => {
                    assert!(
                        response.calls.iter().all(|call| call.id != id),
                        "duplicate tool start"
                    );
                    response.calls.push(ToolCallRequest {
                        id,
                        name,
                        arguments: String::new(),
                    });
                }
                ProviderEvent::ToolInputDelta { id, delta } => {
                    response
                        .calls
                        .iter_mut()
                        .find(|call| call.id == id)
                        .expect("tool arguments must follow their tool start")
                        .arguments
                        .push_str(&delta);
                }
                ProviderEvent::PartialUsage { usage } | ProviderEvent::UsageUpdate { usage } => {
                    response.usage = Some(usage);
                }
                ProviderEvent::Finish {
                    finish_reason,
                    usage,
                } => {
                    assert!(response.finish.is_none(), "duplicate finish event");
                    response.finish = Some(finish_reason);
                    if usage.is_some() {
                        response.usage = usage;
                    }
                }
                ProviderEvent::Error { error } => fail_provider(route, stage, &error),
                ProviderEvent::ResponseState { .. } => {}
            }
        }
        response
    })
    .await;
    let response = result.unwrap_or_else(|_| {
        cancel.cancel();
        panic!("{} {stage}: request exceeded 90 seconds", route.provider);
    });
    assert_eq!(
        response.finish,
        Some(expected_finish),
        "{} {stage}: missing or unexpected finish",
        route.provider
    );
    assert!(
        response.thinking_deltas > 0 && !response.thinking.trim().is_empty(),
        "{} {stage}: no streamed reasoning",
        route.provider
    );
    let usage = response
        .usage
        .expect("server must report authoritative token usage");
    assert!(
        usage.input_tokens > 0 && usage.output_tokens > 0,
        "{} {stage}: empty usage",
        route.provider
    );
    eprintln!(
        "[{} {stage}] model={} elapsed={:.1}s text_deltas={} thinking_deltas={} tools={} finish={} input_tokens={} output_tokens={}",
        route.provider,
        route.model,
        started.elapsed().as_secs_f64(),
        response.text_deltas,
        response.thinking_deltas,
        response.calls.len(),
        response.finish.as_ref().unwrap().as_str(),
        usage.input_tokens,
        usage.output_tokens,
    );
    response
}

async fn streaming(route: Route) {
    let route = route.selected();
    let provider = route.client();
    let response = collect(
        route,
        &provider,
        "stream",
        route.request().with_message(ChatMessage::user(
            "Reply with exactly this text and nothing else: K31_STREAM_OK",
        )),
        FinishReason::EndTurn,
    )
    .await;
    assert!(response.text_deltas > 0, "missing text events");
    assert_eq!(response.text.trim(), "K31_STREAM_OK");
    assert!(response.calls.is_empty(), "unexpected tool call");
}

async fn tool_round_trip(route: Route) {
    let route = route.selected();
    let provider = route.client();
    let mut request = route.request()
        .with_message(ChatMessage::user(
            "Call lookup_fixture_code once with slot alpha. After receiving its result, reply only with the returned code. Do not invent the code.",
        ))
        .with_tools(vec![ToolSpec {
            name: "lookup_fixture_code".into(),
            description: "Return a synthetic test code for the requested slot.".into(),
            parameters: json!({
                "type":"object", "properties":{"slot":{"type":"string", "enum":["alpha"]}},
                "required":["slot"], "additionalProperties":false,
            }),
        }]);
    let first = collect(
        route,
        &provider,
        "tool-call",
        request.clone(),
        FinishReason::ToolUse,
    )
    .await;
    assert_eq!(first.calls.len(), 1, "expected exactly one tool call");
    let call = &first.calls[0];
    assert!(!call.id.is_empty(), "missing tool call identity");
    assert_eq!(call.name, "lookup_fixture_code");
    let args: Value = serde_json::from_str(&call.arguments).expect("valid streamed tool JSON");
    assert_eq!(args, json!({"slot":"alpha"}));
    let call_id = call.id.clone();
    // Preserve the exact accumulated assistant reasoning on the continuation,
    // matching K3.1's required reasoning_content history in the real adapter.
    request.messages.push(
        ChatMessage::assistant_tool_calls(first.text, first.calls)
            .with_thinking(Some(first.thinking)),
    );
    request
        .messages
        .push(ChatMessage::tool(call_id, r#"{"code":"cobalt-7319"}"#));
    let second = collect(
        route,
        &provider,
        "tool-result",
        request,
        FinishReason::EndTurn,
    )
    .await;
    assert_eq!(second.text.trim(), "cobalt-7319");
    assert!(
        second.calls.is_empty(),
        "tool result should complete the exchange"
    );
}

fn synthetic_image() -> ImageSource {
    let pixels = image::RgbImage::from_fn(96, 64, |x, _| {
        image::Rgb(if x < 48 { [0, 0, 255] } else { [255, 0, 0] })
    });
    let mut png = std::io::Cursor::new(Vec::new());
    pixels
        .write_to(&mut png, image::ImageFormat::Png)
        .expect("encode synthetic PNG");
    ImageSource {
        media_type: "image/png".into(),
        data: Some(base64::engine::general_purpose::STANDARD.encode(png.into_inner())),
        url: None,
    }
}

async fn vision(route: Route) {
    let route = route.selected();
    let provider = route.client();
    let response = collect(route, &provider, "vision", route.request().with_message(
        ChatMessage::user_with_images(
            "Name the color of the left half, then the right half of this image. Reply with only two lowercase English color words separated by one space.",
            vec![synthetic_image()],
        ),
    ), FinishReason::EndTurn).await;
    assert_eq!(
        response.text.trim(),
        "blue red",
        "visual result must match actual pixels"
    );
    assert!(response.calls.is_empty(), "unexpected tool call");
}

#[tokio::test]
#[ignore = "live Moonshot K3.1 Pro API; requires paid credential"]
async fn moonshot_k31_streaming_live() {
    streaming(MOONSHOT).await;
}

#[tokio::test]
#[ignore = "live Moonshot K3.1 Pro API; requires paid credential"]
async fn moonshot_k31_tool_round_trip_live() {
    tool_round_trip(MOONSHOT).await;
}

#[tokio::test]
#[ignore = "live Moonshot K3.1 Pro API; requires paid credential"]
async fn moonshot_k31_vision_live() {
    vision(MOONSHOT).await;
}

#[tokio::test]
#[ignore = "live Kimi Code K3.1 Pro API; requires subscription credential"]
async fn kimi_code_k31_streaming_live() {
    streaming(KIMI_CODE).await;
}

#[tokio::test]
#[ignore = "live Kimi Code K3.1 Pro API; requires subscription credential"]
async fn kimi_code_k31_tool_round_trip_live() {
    tool_round_trip(KIMI_CODE).await;
}

#[tokio::test]
#[ignore = "live Kimi Code K3.1 Pro API; requires subscription credential"]
async fn kimi_code_k31_vision_live() {
    vision(KIMI_CODE).await;
}
