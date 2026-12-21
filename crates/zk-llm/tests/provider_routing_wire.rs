//! Provider-specific routing uses the actual HTTP adapter with synthetic local data.
//! These checks exercise wire contracts; they do not claim remote API availability.
use std::time::Duration;

use futures::StreamExt as _;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use zk_llm::secret::KeySelectionStrategy;
use zk_llm::{
    ApiKey, ApiKeyRing, ChatMessage, ChatProvider, ChatRequest, FinishReason, OpenAiCompatProvider,
    ProviderConfig, ProviderEvent, ProviderResponseState, ThinkingMode, ToolCallRequest,
};

struct RecordedRequest {
    headers: String,
    body: Value,
}

async fn read_request(socket: &mut TcpStream) -> RecordedRequest {
    let mut bytes = Vec::new();
    let header_end = loop {
        let mut part = [0; 4096];
        let size = socket.read(&mut part).await.unwrap();
        assert_ne!(size, 0, "request ended before its headers");
        bytes.extend_from_slice(&part[..size]);
        assert!(bytes.len() <= 1024 * 1024, "synthetic request is bounded");
        if let Some(index) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let headers = String::from_utf8(bytes[..header_end].to_vec()).unwrap();
    let length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap();
    assert!(length <= 1024 * 1024);
    while bytes.len() < header_end + length {
        let mut part = [0; 4096];
        let size = socket.read(&mut part).await.unwrap();
        assert_ne!(size, 0, "request ended before its body");
        bytes.extend_from_slice(&part[..size]);
    }
    RecordedRequest {
        headers,
        body: serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap(),
    }
}

async fn server(
    responses: Vec<(u16, String)>,
) -> (String, tokio::task::JoinHandle<Vec<RecordedRequest>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut requests = Vec::new();
        for (status, body) in responses {
            let (mut socket, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
                .await
                .unwrap()
                .unwrap();
            requests.push(read_request(&mut socket).await);
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 {status} Test\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }
        requests
    });
    (url, task)
}

fn completed() -> String {
    "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"Checked\",\"content\":\"5\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":11,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n".into()
}

fn provider(name: &str, url: &str, model: &str) -> OpenAiCompatProvider {
    OpenAiCompatProvider::with_client(
        ProviderConfig::new(
            name,
            url,
            ApiKey::new("synthetic-test-key"),
            model,
            vec![model.into()],
        ),
        // Loopback wire fixtures must not be intercepted by host HTTP proxies.
        reqwest::Client::builder().no_proxy().build().unwrap(),
    )
}

fn continuation(model: &str, thinking: ThinkingMode) -> ChatRequest {
    let mut request = ChatRequest::new(model)
        .with_message(ChatMessage::user("Add 2 and 3"))
        .with_message(
            ChatMessage::assistant_tool_calls(
                "",
                vec![ToolCallRequest {
                    id: "call-add".into(),
                    name: "add".into(),
                    arguments: r#"{"a":2,"b":3}"#.into(),
                }],
            )
            .with_thinking(Some("Use the addition result".into())),
        )
        .with_message(ChatMessage::tool("call-add", "5"));
    request.max_tokens = 131_072;
    request.thinking = thinking;
    request
}

async fn run(provider: &OpenAiCompatProvider, request: ChatRequest) -> Vec<ProviderEvent> {
    tokio::time::timeout(
        Duration::from_secs(10),
        provider
            .chat_stream(request, CancellationToken::new())
            .unwrap()
            .collect::<Vec<_>>(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn interrupted_chat_never_replays_even_before_the_first_text_delta() {
    use std::sync::Arc;
    use zk_llm::{ProviderError, ProviderRegistry, RetryPolicy};

    let done = "data: [DONE]\n\n";
    let usage =
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":3}}\n\n";
    let blank = "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\" \"}]}\n\n";
    for (body, truncated) in [
        (done.to_owned(), false),
        (usage.to_owned(), false),
        (format!("{usage}{done}"), false),
        (format!("{blank}{done}"), false),
        (usage.to_owned(), true),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let mut registry = ProviderRegistry::new()
            .with_retry_policy(RetryPolicy::immediate(2))
            .with_fallback_chain(vec!["deepseek-chat".into()]);
        for (name, model) in [
            ("dashscope", "qwen3.8-flash"),
            ("deepseek", "deepseek-chat"),
        ] {
            registry.register(
                name,
                Arc::new(provider(name, &url, model)),
                vec![model.into()],
            );
        }
        let request = ChatRequest::new("qwen3.8-flash").with_message(ChatMessage::user("ping"));
        let stream = registry
            .chat_stream(request, CancellationToken::new())
            .unwrap();
        let fixture = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let received = read_request(&mut socket).await;
            assert_eq!(received.body["model"], "qwen3.8-flash");
            let length = body.len() + usize::from(truncated);
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
            drop(socket);
            listener.accept().await.unwrap();
            panic!("interrupted generation was retried or sent to another provider");
        };
        let events = tokio::select! {
            () = fixture => unreachable!(),
            events = stream.collect::<Vec<_>>() => events,
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("stream did not finish"),
        };
        let expected = if truncated {
            "INTERRUPTED_CHAT_STREAM"
        } else {
            "INCOMPLETE_CHAT_STREAM"
        };
        assert!(
            matches!(events.last(), Some(ProviderEvent::Error {
            error: ProviderError::Stream { code, .. }
        }) if code == expected),
            "{events:?}"
        );
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, ProviderEvent::Finish { .. }))
        );
    }
}

#[tokio::test]
async fn corrupted_tool_stream_never_releases_a_valid_looking_tool_finish() {
    use std::sync::Arc;
    use zk_llm::{ProviderRegistry, RetryPolicy};

    // Dropping just the middle frame would leave syntactically valid but different arguments.
    let start = json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"edit-1",
        "function":{"name":"Edit","arguments":"{\"new_string\":\"A"}}]}}]});
    let finish = json!({"choices":[{"delta":{"tool_calls":[{"index":0,
        "function":{"arguments":"C\"}"}}]},"finish_reason":"tool_calls"}]});
    let ended = format!("data: {finish}\n\ndata: [DONE]\n\n");
    let bad_calls = [
        json!([{"index":0,"function":{"arguments":{"text":"B"}}}]),
        json!({"index":0,"function":{"arguments":"B"}}),
        json!(["B"]),
        json!([{"index":"broken","function":{"arguments":"B"}}]),
        json!([{"index":0,"function":["B"]}]),
        json!([{"index":0,"id":false}]),
        json!([{"index":0,"function":{"name":3}}]),
        json!([{"index":0,"id":"another"}]),
        json!([{"index":0,"function":{"name":"Write"}}]),
    ]
    .map(|calls| {
        let frame = json!({"choices":[{"delta":{"tool_calls":calls}}]});
        format!("data: {frame}\n\n{ended}")
    });
    let cases = [
        format!("data: {{bad json\n\n{ended}"),
        format!("data: []\n\n{ended}"),
        format!("data: {finish}"),
        format!("data: {finish}\n\ndata: [DONE]"),
    ];
    for suffix in cases.into_iter().chain(bad_calls) {
        let (url, captured) = server(vec![(200, format!("data: {start}\n\n{suffix}"))]).await;
        let model = "deepseek-flash";
        let mut registry = ProviderRegistry::new().with_retry_policy(RetryPolicy::immediate(2));
        registry.register(
            "deepseek",
            Arc::new(provider("deepseek", &url, model)),
            vec![model.into()],
        );
        let request = ChatRequest::new(model).with_message(ChatMessage::user("edit"));
        let events = registry
            .chat_stream(request, CancellationToken::new())
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert_eq!(captured.await.unwrap().len(), 1);
        assert!(
            matches!(events.last(), Some(ProviderEvent::Error { error })
            if error.diagnostic_code() == "MODEL_RESPONSE_INTERRUPTED" && !error.is_retryable()),
            "{events:?}"
        );
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, ProviderEvent::Finish { .. }))
        );
    }
}

#[derive(Debug, Default)]
struct PhysicalCalls(std::sync::Mutex<Vec<zk_llm::LlmCallFinished>>);

impl zk_llm::LlmCallObserver for PhysicalCalls {
    fn call_started(
        &self,
        _: zk_llm::LlmCallStarted,
    ) -> futures::future::BoxFuture<'static, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
    fn call_finished(
        &self,
        call: zk_llm::LlmCallFinished,
    ) -> futures::future::BoxFuture<'static, Result<(), String>> {
        self.0.lock().unwrap().push(call);
        Box::pin(async { Ok(()) })
    }
}

async fn native_stream(route: &str, body: String) -> (Vec<ProviderEvent>, zk_llm::LlmCallFinished) {
    use std::sync::Arc;
    use zk_llm::{
        AnthropicProvider, LlmExecutionAttribution, ProviderProtocol, ProviderRegistry, RetryPolicy,
    };

    let (url, captured) = server(vec![(200, body)]).await;
    let (model, adapter, path): (_, Arc<dyn ChatProvider>, _) = match route {
        "anthropic" => {
            let model = "claude-sonnet-4-6";
            let config = ProviderConfig::new(
                route,
                url.strip_suffix("/v1").unwrap(),
                ApiKey::new("synthetic"),
                model,
                vec![model.into()],
            )
            .with_protocol(ProviderProtocol::AnthropicNative);
            (
                model,
                Arc::new(AnthropicProvider::with_client(
                    config,
                    reqwest::Client::builder().no_proxy().build().unwrap(),
                )),
                "/v1/messages",
            )
        }
        "deepseek" => {
            let model = "deepseek-flash";
            (
                model,
                Arc::new(provider(route, &url, model)),
                "/v1/chat/completions",
            )
        }
        "openai" => {
            let model = "gpt-6.3-astra";
            (
                model,
                Arc::new(provider(route, &url, model)),
                "/v1/responses",
            )
        }
        _ => unreachable!(),
    };
    let mut registry = ProviderRegistry::new().with_retry_policy(RetryPolicy::immediate(2));
    registry.register(route, adapter, vec![model.into()]);
    let ledger = Arc::new(PhysicalCalls::default());
    let request = ChatRequest::new(model)
        .with_message(ChatMessage::user("test"))
        .with_execution(
            LlmExecutionAttribution::new("task", "run", "conversation"),
            ledger.clone(),
        );
    let events = registry
        .chat_stream(request, CancellationToken::new())
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert!(
        captured.await.unwrap()[0]
            .headers
            .starts_with(&format!("POST {path} "))
    );
    let mut calls = ledger.0.lock().unwrap();
    assert_eq!(calls.len(), 1, "unexpected retry: {calls:?}");
    let call = calls.pop().unwrap();
    let transport = call.transport.as_ref().unwrap();
    assert!(transport.request_bytes > 0);
    assert_eq!(transport.consumed_bytes, transport.request_bytes);
    assert_eq!(transport.http_status, Some(200));
    let headers = transport.headers_ms.unwrap();
    let first_byte = transport.first_byte_ms.unwrap();
    assert!(headers <= first_byte && first_byte <= transport.elapsed_ms);
    assert!(transport.body_reads > 0);
    (events, call)
}

#[tokio::test]
async fn small_context_fallback_rechecks_wire_budget_before_sending() {
    use std::sync::Arc;
    use zk_llm::{ProviderError, ProviderRegistry, RetryPolicy};
    let (url, captured) = server(vec![(503, "{}".into())]).await;
    let mut registry = ProviderRegistry::new()
        .with_retry_policy(RetryPolicy::none())
        .with_fallback_chain(vec!["deepseek-flash".into(), "moonshot-v1-128k".into()]);
    for (route, model) in [
        ("deepseek", "deepseek-flash"),
        ("moonshot", "moonshot-v1-128k"),
    ] {
        registry.register(
            route,
            Arc::new(provider(route, &url, model)),
            vec![model.into()],
        );
    }
    let request = ChatRequest::new("deepseek-flash")
        .with_max_tokens(256)
        .with_message(ChatMessage::user("a".repeat(700_000)));
    let events = registry
        .chat_stream(request, CancellationToken::new())
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert!(
        matches!(events.as_slice(),
            [ProviderEvent::Error {error: ProviderError::Preflight{message}}] if message.contains("CONTEXT_BUDGET_EXCEEDED")
        ),
        "{events:?}"
    );
    assert_eq!(captured.await.unwrap()[0].body["model"], "deepseek-flash");
}

#[tokio::test]
async fn invalid_chat_batches_never_finish_or_replay_and_account_same_frame_usage() {
    let writer = json!({"index":0,"id":"w","function":{"name":"Write","arguments":"{}"}});
    for mut frame in [
        json!({"error":{"message":"failure"}}),
        json!({"choices":[{"error":{"code":"402"}}]}),
        json!({"choices":[{"delta":{"tool_calls":[writer,{"index":1,"id":"unfinished"}]},"finish_reason":"tool_calls"}]}),
        json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]}),
        json!({"choices":[{"delta":{"tool_calls":[writer]},"finish_reason":"stop"}]}),
        json!({"choices":[{"delta":{"tool_calls":[writer]},"finish_reason":"content_filter"}]}),
        json!({"choices":[{"delta":{"tool_calls":[writer]},"finish_reason":"error"}]}),
        json!({"choices":[{"delta":{"tool_calls":[writer]},"finish_reason":"length"}]}),
    ] {
        frame["usage"] = json!({"prompt_tokens":6,"completion_tokens":4});
        let (events, call) =
            native_stream("deepseek", format!("data: {frame}\n\ndata: [DONE]\n\n")).await;
        assert_eq!(call.status, zk_llm::LlmCallStatus::Failed, "{events:?}");
        assert!(call.usage_complete);
        assert_eq!(call.usage.unwrap().output_tokens, 4);
        assert!(matches!(events.last(), Some(ProviderEvent::Error { .. })));
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, ProviderEvent::Finish { .. }))
        );
    }
}

#[tokio::test]
async fn native_stream_anthropic_requires_closed_blocks_and_message_stop() {
    let frame = |event: Value| format!("data: {event}\n\n");
    let start = frame(
        json!({"type":"message_start","message":{"usage":{"input_tokens":10,"output_tokens":0}}}),
    );
    let block = frame(
        json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"w1","name":"Write","input":{}}}),
    );
    let delta = |value: Value| {
        frame(json!({"type":"content_block_delta","index":0,
        "delta":{"type":"input_json_delta","partial_json":value}}))
    };
    // If a bad middle frame is silently dropped, the surviving fragments form valid JSON.
    let first = delta(json!("{\"content\":\"A"));
    let prefix = format!("{start}{block}{first}");
    let suffix = delta(json!("C\"}"));
    let malformed = delta(json!({"text":"B"}));
    let unindexed = frame(
        json!({"type":"content_block_delta","delta":{"type":"input_json_delta","partial_json":"B"}}),
    );
    let close = frame(json!({"type":"content_block_stop","index":0}));
    let reason = frame(
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":8}}),
    );
    let stop = frame(json!({"type":"message_stop"}));
    let error = frame(json!({"type":"error","error":{"type":"overloaded_error"}}));
    let valid = format!("{prefix}{suffix}{close}{reason}");
    let (events, call) = native_stream("anthropic", format!("{valid}{stop}")).await;
    assert_eq!(call.status, zk_llm::LlmCallStatus::Completed);
    assert!(matches!(
        events.last(),
        Some(ProviderEvent::Finish {
            finish_reason: FinishReason::ToolUse,
            ..
        })
    ));
    assert_eq!(call.usage.unwrap().output_tokens, 8);
    assert!(call.usage_complete);

    for (body, output) in [
        (valid.clone(), 8),
        (format!("{valid}{}", stop.trim_end()), 8),
        (format!("{prefix}{suffix}{reason}{stop}"), 8),
        (format!("{prefix}{suffix}{close}{stop}"), 0),
        (format!("{prefix}{close}{suffix}{reason}{stop}"), 0),
        (
            format!("{prefix}{malformed}{suffix}{close}{reason}{stop}"),
            0,
        ),
        (
            format!("{prefix}{unindexed}{suffix}{close}{reason}{stop}"),
            0,
        ),
        (format!("{start}{error}"), 0),
        (format!("{valid}{error}{stop}"), 8),
    ] {
        let (events, call) = native_stream("anthropic", body).await;
        assert_eq!(call.status, zk_llm::LlmCallStatus::Failed, "{events:?}");
        assert_eq!(call.usage.unwrap().output_tokens, output);
        assert_eq!(call.usage_complete, output == 8, "{events:?}");
        assert!(
            matches!(events.last(), Some(ProviderEvent::Error { .. })),
            "{events:?}"
        );
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, ProviderEvent::Finish { .. }))
        );
    }
}

#[tokio::test]
async fn native_stream_responses_reports_failed_usage_without_replay_or_tool_dispatch() {
    let usage =
        json!({"input_tokens":9,"output_tokens":3,"input_tokens_details":{"cached_tokens":4}});
    let call = json!({"type":"function_call","call_id":"c","name":"Write","arguments":"{}","status":"incomplete"});
    for frame in [
        json!({"type":"response.completed","response":{"usage":usage,"output":[call]}}),
        json!({"type":"response.incomplete","response":{"incomplete_details":{"reason":"max_output_tokens"},"usage":usage,"output":[call]}}),
        json!({"type":"response.failed","response":{"error":{"code":"server_error"},"usage":usage}}),
        json!({"type":"error","code":"rate_limit_exceeded","usage":usage}),
    ] {
        let (events, finished) = native_stream("openai", format!("data: {frame}\n\n")).await;
        assert_eq!(finished.status, zk_llm::LlmCallStatus::Failed, "{events:?}");
        let actual = finished.usage.unwrap();
        assert_eq!(
            (
                actual.input_tokens,
                actual.output_tokens,
                actual.cache_read_input_tokens
            ),
            (9, 3, 4)
        );
        assert!(
            matches!(
                events.as_slice(),
                [
                    ProviderEvent::UsageUpdate { .. },
                    ProviderEvent::Error { .. }
                ]
            ),
            "{events:?}"
        );
    }
}

#[tokio::test]
async fn native_stream_responses_requires_a_complete_terminal_line_for_tools() {
    let terminal = json!({"type":"response.completed","response":{"status":"completed","output":[
        {"type":"function_call","call_id":"c","name":"Write","arguments":"{}","status":"completed"}
    ],"usage":{"input_tokens":20,"output_tokens":3}}});
    let (events, call) = native_stream("openai", format!("data: {terminal}")).await;
    assert_eq!(call.status, zk_llm::LlmCallStatus::Failed);
    assert!(
        matches!(events.as_slice(), [ProviderEvent::Error {error}] if error.diagnostic_code() == "MODEL_RESPONSE_INTERRUPTED")
    );
    let (events, call) = native_stream("openai", format!("data: {terminal}\n\n")).await;
    assert_eq!(call.status, zk_llm::LlmCallStatus::Completed);
    assert!(matches!(
        events.last(),
        Some(ProviderEvent::Finish {
            finish_reason: FinishReason::ToolUse,
            ..
        })
    ));
}

#[tokio::test]
async fn native_stream_responses_exposes_refusal_text_exactly_once() {
    let terminal = json!({"type":"response.completed","response":{"output":[
        {"type":"message","role":"assistant","content":[{"type":"refusal","refusal":"无法完成请求"}]}
    ],"usage":{"input_tokens":20,"output_tokens":3}}});
    for prefix in [
        "",
        "data: {\"type\":\"response.refusal.delta\",\"delta\":\"无法\"}\n\n",
    ] {
        let (events, call) = native_stream("openai", format!("{prefix}data: {terminal}\n\n")).await;
        assert_eq!(call.status, zk_llm::LlmCallStatus::Completed);
        let text: String = events
            .iter()
            .filter_map(|event| match event {
                ProviderEvent::TextDelta { text } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(text, "无法完成请求");
    }
}

#[tokio::test]
async fn chat_placeholders_keep_tool_identity_and_usage() {
    let body = concat!(
        ": ping\n\ndata: \n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":null}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"a\",\"function\":{\"name\":\"Read\",\"arguments\":\"{\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":null,\"function\":{\"name\":\"\",\"arguments\":null}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":3}}\n\ndata: [DONE]\n\n"
    );
    let model = "deepseek-flash";
    let (url, captured) = server(vec![(200, body.into())]).await;
    let events = run(
        &provider("deepseek", &url, model),
        ChatRequest::new(model).with_message(ChatMessage::user("read")),
    )
    .await;
    assert_eq!(captured.await.unwrap().len(), 1);
    assert!(
        matches!(events.as_slice(), [
        ProviderEvent::ToolUseStart { id, .. },
        ProviderEvent::ToolInputDelta { delta: first, .. },
        ProviderEvent::ToolInputDelta { delta: last, .. },
        ProviderEvent::Finish { finish_reason: FinishReason::ToolUse, .. },
        ProviderEvent::UsageUpdate { usage }
    ] if id == "a" && first == "{" && last == "}" && usage.input_tokens == 9 && usage.output_tokens == 3),
        "{events:?}"
    );
}

#[tokio::test]
async fn chat_in_band_errors_retain_status_and_cannot_be_completed_as_success() {
    use zk_llm::ProviderError;

    let model = "openrouter/anthropic/claude-fable-5.2";
    let cases = [
        (json!({"error":{"code":"402"}}), Some(402)),
        (json!({"error":{"type":"authentication_error"}}), Some(401)),
        (
            json!({"choices":[{"error":{"status":403},"finish_reason":"stop"}]}),
            Some(403),
        ),
        (json!({"error":{"type":"rate_limit_error"}}), Some(429)),
        (json!({"error":{"code":"unclassified"}}), None),
    ];
    for (frame, status) in cases {
        let (url, captured) =
            server(vec![(200, format!("data: {frame}\n\n{}", completed()))]).await;
        let events = run(
            &provider("openrouter", &url, model),
            ChatRequest::new(model).with_message(ChatMessage::user("ping")),
        )
        .await;
        assert_eq!(captured.await.unwrap().len(), 1);
        let [ProviderEvent::Error { error }] = events.as_slice() else {
            panic!("expected one terminal error, got {events:?}")
        };
        match error {
            ProviderError::Http { status: actual, .. } => assert_eq!(Some(*actual), status),
            ProviderError::Stream { .. } => assert_eq!(status, None),
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(error.is_retryable(), status == Some(429));
    }
}

#[tokio::test]
async fn accepted_generations_are_not_replayed_on_disconnect_redirect_or_hidden_progress() {
    use std::sync::Arc;
    use zk_llm::{ProviderRegistry, RetryPolicy};

    let direct = "gpt-6.3-astra";
    let claude = "anthropic/claude-fable-5.2";
    let failed = r#"data: {"type":"error","code":"server_error"}"#;
    for (route,model,status,body) in [
        ("openai",direct,0,String::new()),
        ("openai",direct,307,String::new()),
        ("openai",direct,308,String::new()),
        ("deepseek","deepseek-flash",200,"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"started\"}]}}]}\n\ndata: {\"error\":{\"code\":502}}\n\n".into()),
        ("openai",direct,200,"data: {\"type\":\"response.created\"}\n\n".into()),
        ("openai",direct,200,format!("data: {{\"type\":\"response.function_call_arguments.delta\"}}\n\n{failed}\n\n")),
        ("openai",direct,200,format!("data: {{\"type\":\"response.reasoning_text.done\"}}\n\n{failed}\n\n")),
        ("zenmux",claude,200,"data: {\"choices\":[{\"delta\":{\"reasoning_details\":[{\"signature\":\"partial\"}]}}]}\n\ndata: {\"error\":{\"code\":502}}\n\n".into()),
    ] {
        let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base=format!("http://{}/v1",listener.local_addr().unwrap());
        let config=ProviderConfig::new(route, &base, ApiKey::new("synthetic"),model,vec![model.into()]);
        let mut registry=ProviderRegistry::new().with_retry_policy(RetryPolicy::immediate(2));
        registry.register(route,Arc::new(OpenAiCompatProvider::new(config).unwrap()),vec![model.into()]);
        let request=ChatRequest::new(model).with_message(ChatMessage::user("ping"));
        let stream=registry.chat_stream(request,CancellationToken::new()).unwrap();
        let fixture=async {
            let (mut socket,_)=listener.accept().await.unwrap();
            let recorded=read_request(&mut socket).await;
            assert_eq!(recorded.body["model"],model);
            if status!=0 {
                let reply=format!("HTTP/1.1 {status} Test\r\nLocation: {base}/replay\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
            drop(socket);
            listener.accept().await.unwrap();
            panic!("generation was replayed after {status} {body}");
        };
        let events=tokio::select! {
            ()=fixture=>unreachable!(),
            events=stream.collect::<Vec<_>>()=>events,
            ()=tokio::time::sleep(Duration::from_secs(5))=>panic!("stream did not finish"),
        };
        assert!(matches!(events.last(),Some(ProviderEvent::Error{error}) if !error.is_retryable()),"{events:?}");
        assert!(!events.iter().any(|e|matches!(e,ProviderEvent::Finish{..} | ProviderEvent::ToolUseStart{..})));
    }
}

fn assert_completed(events: &[ProviderEvent]) {
    assert!(
        events
            .iter()
            .all(|event| !matches!(event, ProviderEvent::Error { .. })),
        "unexpected provider events: {events:?}"
    );
    assert!(events.iter().any(|event| matches!(
        event,
        ProviderEvent::Finish {
            finish_reason: FinishReason::EndTurn,
            ..
        }
    )));
}

#[tokio::test]
async fn kimi_subscription_and_moonshot_respect_thinking_without_losing_tool_history() {
    let (url, captured) = server(vec![(200, completed()); 3]).await;
    for thinking in [ThinkingMode::Disabled, ThinkingMode::Adaptive] {
        assert_completed(
            &run(
                &provider("kimi-code", &url, "k3"),
                continuation("k3", thinking),
            )
            .await,
        );
    }
    let mut direct = continuation("kimi-k3", ThinkingMode::Disabled);
    direct.max_tokens = 512;
    assert_completed(&run(&provider("moonshot", &url, "kimi-k3"), direct).await);
    let requests = captured.await.unwrap();
    for (index, request) in requests[..2].iter().enumerate() {
        assert!(request.headers.starts_with("POST /v1/chat/completions "));
        assert!(
            request
                .headers
                .to_ascii_lowercase()
                .contains("authorization: bearer synthetic-test-key")
        );
        let body = &request.body;
        assert_eq!(body["max_tokens"], 131_072);
        assert!(body.get("max_completion_tokens").is_none());
        if index == 0 {
            assert_eq!(body["thinking"]["type"], "disabled");
            assert!(body.get("reasoning_effort").is_none());
        } else {
            assert_eq!(body["thinking"]["type"], "enabled");
            assert_eq!(body["reasoning_effort"], "max");
        }
        assert_eq!(body["stream_options"]["include_usage"], true);
        assert_eq!(
            body["messages"][1]["reasoning_content"],
            "Use the addition result"
        );
        assert_eq!(
            body["messages"][1]["tool_calls"][0]["function"]["arguments"],
            r#"{"a":2,"b":3}"#
        );
        assert_eq!(body["messages"][2]["tool_call_id"], "call-add");
    }
    let direct = &requests[2].body;
    assert_eq!(direct["model"], "kimi-k3");
    assert_eq!(direct["max_completion_tokens"], 512);
    assert!(direct.get("max_tokens").is_none());
    assert_eq!(direct["thinking"]["type"], "disabled");
    assert!(direct.get("reasoning_effort").is_none());
}

#[tokio::test]
async fn kimi_highspeed_streams_and_summaries_use_the_correct_channel_contract() {
    use zk_llm::SummaryThinkingMode::{Low, Max, Off};
    let summary_response = json!({
        "choices":[{"message":{"content":"summary"},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":11,"completion_tokens":2}
    })
    .to_string();
    let options = [
        (ThinkingMode::Disabled, None),
        (ThinkingMode::Adaptive, None),
        (ThinkingMode::Enabled, None),
        (ThinkingMode::Disabled, Some(Off)),
        (ThinkingMode::Disabled, Some(Low)),
        (ThinkingMode::Disabled, Some(Max)),
    ];
    for (name, model) in [
        ("moonshot", "kimi-k3.1-pro-highspeed"),
        ("kimi-code", "k3.1-pro-highspeed"),
        ("kimi-code", "kimi-for-coding"),
    ] {
        let responses = options
            .iter()
            .map(|(_, summary)| {
                let body = if summary.is_some() {
                    summary_response.clone()
                } else {
                    completed()
                };
                (200, body)
            })
            .collect();
        let (url, captured) = server(responses).await;
        let client = provider(name, &url, model);
        for (thinking, summary) in options {
            let mut request = continuation(model, thinking);
            request.summary_thinking = summary;
            let events = run(&client, request).await;
            assert_completed(&events);
            if summary.is_none() {
                assert!(events.iter().any(|event| matches!(
                    event, ProviderEvent::ThinkingDelta { thinking } if thinking == "Checked"
                )));
            }
        }
        for (request, (_, summary)) in captured.await.unwrap().into_iter().zip(options) {
            let body = request.body;
            assert_eq!(body["model"], model);
            assert_eq!(body["reasoning_effort"], "max");
            if name == "moonshot" {
                assert_eq!(body["max_completion_tokens"], 131_072);
                assert!(body.get("max_tokens").is_none());
                assert!(body.get("thinking").is_none());
            } else {
                assert_eq!(body["max_tokens"], 131_072);
                assert!(body.get("max_completion_tokens").is_none());
                assert_eq!(body["thinking"]["type"], "enabled");
            }
            assert_eq!(body["stream"], summary.is_none());
            if summary.is_some() {
                assert!(body.get("stream_options").is_none());
            } else {
                assert_eq!(body["stream_options"]["include_usage"], true);
            }
            assert_eq!(
                body["messages"][1]["reasoning_content"],
                "Use the addition result"
            );
            assert_eq!(body["messages"][2]["tool_call_id"], "call-add");
        }
    }
}

#[tokio::test]
async fn kimi_pro_routes_always_think_with_supported_efforts_and_preserve_tool_history() {
    use zk_llm::ReasoningEffort::{High, Low, Max};
    let options = [
        (ThinkingMode::Disabled, None),
        (ThinkingMode::Adaptive, None),
        (ThinkingMode::Disabled, Some(Low)),
        (ThinkingMode::Enabled, Some(High)),
        (ThinkingMode::Enabled, Some(Max)),
    ];
    let routes = [("moonshot", "kimi-k3.1-pro"), ("kimi-code", "k3.1-pro")];
    let (url, captured) = server(vec![(200, completed()); routes.len() * options.len()]).await;
    for (name, model) in routes {
        for (thinking, effort) in options {
            let mut request = continuation(model, thinking);
            request.reasoning_effort = effort;
            let events = run(&provider(name, &url, model), request).await;
            assert_completed(&events);
            assert!(events.iter().any(|event| matches!(
                event, ProviderEvent::ThinkingDelta { thinking } if thinking == "Checked"
            )));
        }
    }
    let requests = captured.await.unwrap();
    for ((name, model), batch) in routes.into_iter().zip(requests.chunks(options.len())) {
        for ((_, effort), request) in options.into_iter().zip(batch) {
            assert!(request.headers.starts_with("POST /v1/chat/completions "));
            let body = &request.body;
            assert_eq!(body["model"], model);
            assert_eq!(body["thinking"]["type"], "enabled");
            assert_eq!(body["reasoning_effort"], effort.unwrap_or(Max).as_str());
            let (token_key, absent_key) = if name == "kimi-code" {
                ("max_tokens", "max_completion_tokens")
            } else {
                ("max_completion_tokens", "max_tokens")
            };
            assert_eq!(body[token_key], 131_072);
            assert!(body.get(absent_key).is_none());
            assert_eq!(body["stream_options"]["include_usage"], true);
            assert_eq!(
                body["messages"][1]["reasoning_content"],
                "Use the addition result"
            );
            assert_eq!(
                body["messages"][1]["tool_calls"][0]["function"]["arguments"],
                r#"{"a":2,"b":3}"#
            );
            assert_eq!(body["messages"][2]["tool_call_id"], "call-add");
        }
    }
}

#[tokio::test]
async fn kimi_pro_summaries_keep_thinking_and_honor_low_effort() {
    use zk_llm::SummaryThinkingMode::{Low, Max, Off};
    let response = json!({"choices":[{"message":{"content":"summary"},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":11,"completion_tokens":2}})
    .to_string();
    let routes = [("moonshot", "kimi-k3.1-pro"), ("kimi-code", "k3.1-pro")];
    let (url, captured) = server(vec![(200, response); routes.len() * 3]).await;
    for (name, model) in routes {
        for summary in [Off, Low, Max] {
            let mut request = ChatRequest::new(model)
                .with_message(ChatMessage::user("public summary test"))
                .with_thinking(ThinkingMode::Disabled);
            request.summary_thinking = Some(summary);
            assert_completed(&run(&provider(name, &url, model), request).await);
        }
    }
    for batch in captured.await.unwrap().chunks(3) {
        for (request, effort) in batch.iter().zip(["max", "low", "max"]) {
            assert_eq!(request.body["thinking"]["type"], "enabled");
            assert_eq!(request.body["reasoning_effort"], effort);
            assert_eq!(request.body["stream"], false);
            assert!(request.body.get("stream_options").is_none());
        }
    }
}

#[tokio::test]
async fn kimi_pro_rejects_unsupported_effort_before_http() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    for (name, model) in [("moonshot", "kimi-k3.1-pro"), ("kimi-code", "k3.1-pro")] {
        for effort in [
            zk_llm::ReasoningEffort::Medium,
            zk_llm::ReasoningEffort::XHigh,
        ] {
            let mut request = ChatRequest::new(model).with_thinking(ThinkingMode::Disabled);
            request.reasoning_effort = Some(effort);
            let result = provider(name, &url, model).chat_stream(request, CancellationToken::new());
            assert!(
                matches!(result, Err(zk_llm::ProviderError::Preflight { message })
                if message.starts_with("UNSUPPORTED_REASONING_EFFORT:"))
            );
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err(),
        "unsupported effort must fail before opening any HTTP connection"
    );
}

#[tokio::test]
async fn bailian_glm_uses_local_route_identity_and_its_distinct_wire_parameters() {
    let (url, captured) = server(vec![(200, completed()); 2]).await;
    let mut sub = continuation("bailian/glm-5.4", ThinkingMode::Adaptive);
    sub.max_tokens = 65_536;
    assert_completed(
        &run(
            &provider("dashscope-token-plan", &url, "bailian/glm-5.4"),
            sub,
        )
        .await,
    );
    let mut direct = continuation("glm-5.4", ThinkingMode::Adaptive);
    direct.max_tokens = 512;
    assert_completed(&run(&provider("zhipu", &url, "glm-5.4"), direct).await);
    let requests = captured.await.unwrap();
    let body = &requests[0].body;
    assert_eq!(body["model"], "glm-5.4");
    assert_eq!(body["max_tokens"], 65_536);
    assert_eq!(body["enable_thinking"], true);
    assert_eq!(body["reasoning_effort"], "max");
    assert_eq!(body["clear_thinking"], false);
    assert!(body.get("thinking").is_none());
    assert!(body.get("tool_stream").is_none());
    assert_eq!(body["messages"][2]["content"], "5");
    let direct = &requests[1].body;
    assert_eq!(direct["model"], "glm-5.4");
    assert_eq!(direct["thinking"]["type"], "enabled");
    assert!(direct.get("enable_thinking").is_none());
}

#[tokio::test]
async fn openrouter_tool_continuation_keeps_exact_detail_sequence_without_display_text() {
    use std::fmt::Write as _;

    let model = "openrouter/anthropic/claude-fable-5.2";
    let details = json!([
        {"type":"reasoning.text","index":0,"text":"One ","signature":"a"},
        {"type":"reasoning.text","index":0,"text":"two","signature":"b"},
        {"type":"reasoning.encrypted","index":1,"data":"opaque"}
    ]);
    let mut body = String::new();
    for item in details.as_array().unwrap() {
        let delta = json!({"reasoning":item["text"], "reasoning_details":[item]});
        let frame = json!({"choices":[{"delta":delta}]});
        write!(body, "data: {frame}\n\n").unwrap();
    }
    let tools = json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call-add",
        "function":{"name":"add","arguments":"{\"a\":2,\"b\":3}"}}]},"finish_reason":"tool_calls"}]});
    write!(body, "data: {tools}\n\ndata: [DONE]\n\n").unwrap();
    let (url, captured) = server(vec![(200, body), (200, completed())]).await;
    let router = provider("openrouter", &url, model);
    let events = run(
        &router,
        ChatRequest::new(model).with_message(ChatMessage::user("Add 2 and 3")),
    )
    .await;
    let mut display = String::new();
    let mut output = Vec::new();
    for event in events {
        match event {
            ProviderEvent::ThinkingDelta { thinking } => display.push_str(&thinking),
            ProviderEvent::ResponseState { state } => {
                assert_eq!(state.provider, "openrouter");
                assert_eq!(state.model, model);
                output.extend(state.output);
            }
            ProviderEvent::Error { error } => panic!("{error}"),
            _ => {}
        }
    }
    assert_eq!(display, "One two");
    let mut request =
        continuation(model, ThinkingMode::Adaptive).with_system_prompt(Some("math".into()));
    request.messages[1].provider_state = Some(ProviderResponseState {
        provider: "openrouter".into(),
        model: model.into(),
        output,
    });
    assert_completed(&run(&router, request).await);
    let requests = captured.await.unwrap();
    let assistant = &requests[1].body["messages"][2];
    assert_eq!(assistant["reasoning_details"], details);
    assert!(assistant.get("reasoning_content").is_none());
}

#[tokio::test]
async fn openrouter_replays_opaque_state_only_to_the_original_provider_and_model() {
    const MODEL: &str = "openrouter/openai/gpt-6-astra";
    let (url, captured) = server(vec![(200, completed()); 3]).await;
    for (name, model) in [
        ("openrouter", MODEL),
        ("openrouter", "openrouter/anthropic/claude-fable-5.1"),
        ("other-provider", MODEL),
    ] {
        let mut request = continuation(model, ThinkingMode::Disabled);
        request.messages[1].provider_state = Some(ProviderResponseState {
            provider: "openrouter".into(),
            model: MODEL.into(),
            output: vec![json!({"type":"openrouter_reasoning","reasoning_details":[{
                "type":"reasoning.encrypted","id":"reasoning-1","data":"sealed-only-original"
            }]})],
        });
        assert_completed(&run(&provider(name, &url, model), request).await);
    }
    let requests = captured.await.unwrap();
    assert_eq!(requests[0].body["model"], "openai/gpt-6-astra");
    assert_eq!(requests[0].body["reasoning"], json!({"enabled": false}));
    assert_eq!(requests[0].body["provider"]["require_parameters"], true);
    for request in &requests[..2] {
        assert!(
            request.body["messages"][1]
                .get("reasoning_content")
                .is_none()
        );
    }
    assert_eq!(
        requests[0].body["messages"][1]["reasoning_details"][0]["data"],
        "sealed-only-original"
    );
    for request in &requests[1..] {
        assert!(!request.body.to_string().contains("sealed-only-original"));
    }
}

#[tokio::test]
async fn claude_streaming_rate_limit_cools_the_credential_named_by_the_request() {
    let model = "anthropic/claude-fable-5.2";
    let error =
        "data: {\"error\":{\"type\":\"rate_limit_error\",\"message\":\"busy\"}}\n\n".to_owned();
    let (url, captured) = server(vec![(200, error), (200, completed())]).await;
    let keys = ApiKeyRing::with_strategy(
        vec![
            ApiKey::new("synthetic-first"),
            ApiKey::new("synthetic-second"),
        ],
        KeySelectionStrategy::PriorityFailover,
    );
    let provider = OpenAiCompatProvider::with_client(
        ProviderConfig::with_keys("zenmux", url, keys, model, vec![model.into()]),
        reqwest::Client::builder().no_proxy().build().unwrap(),
    );
    let events = run(&provider, ChatRequest::new(model)).await;
    assert!(
        matches!(
            events.last(),
            Some(ProviderEvent::Error {
                error: zk_llm::ProviderError::Http { status: 429, .. }
            })
        ),
        "{events:?}"
    );
    assert_completed(&run(&provider, ChatRequest::new(model)).await);
    let requests = captured.await.unwrap();
    assert!(requests[0].headers.contains("Bearer synthetic-first"));
    assert!(requests[1].headers.contains("Bearer synthetic-second"));
}

#[tokio::test]
async fn zenmux_quota_failure_cools_the_used_credential_for_later_requests() {
    for (status, kind) in [(402, "quote_exceeded"), (404, "model_not_available")] {
        let error = json!({"error":{"type":kind,"message":"subscription exhausted"}}).to_string();
        let finished = "data: {\"type\":\"response.completed\",\"response\":{\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n".to_owned();
        let (url, captured) = server(vec![
            (status, error),
            (200, finished.clone()),
            (200, finished),
        ])
        .await;
        // This explicitly constructed ring represents the paid-failover opt-in.
        // Environment opt-in filtering is tested separately in config.rs.
        let keys = ApiKeyRing::with_strategy(
            vec![ApiKey::new("sk-ss-v1-sub"), ApiKey::new("sk-ai-v1-paid")],
            KeySelectionStrategy::PriorityFailover,
        );
        let model = "openai/gpt-5.6-sol";
        let provider = OpenAiCompatProvider::with_client(
            ProviderConfig::with_keys("zenmux", url, keys, model, vec![model.into()]),
            reqwest::Client::builder().no_proxy().build().unwrap(),
        );
        let first = run(&provider, ChatRequest::new(model)).await;
        assert!(
            matches!(first.last(), Some(ProviderEvent::Error {error}) if !error.is_retryable()),
            "{first:?}"
        );
        for _ in 0..2 {
            assert_completed(&run(&provider, ChatRequest::new(model)).await);
        }
        let requests = captured.await.unwrap();
        for (request, credential) in
            requests
                .iter()
                .zip(["sk-ss-v1-sub", "sk-ai-v1-paid", "sk-ai-v1-paid"])
        {
            assert!(request.headers.starts_with("POST /v1/responses "));
            assert_eq!(request.body["reasoning"], json!({"effort":"none"}));
            assert!(
                request
                    .headers
                    .to_ascii_lowercase()
                    .contains(&format!("authorization: bearer {credential}"))
            );
        }
    }
}

#[tokio::test]
async fn deepseek_wire_honors_disabled_and_preserves_adaptive_explicit_effort() {
    use zk_llm::ReasoningEffort::{High, Low, Max};
    let options = [
        (ThinkingMode::Disabled, None),
        (ThinkingMode::Adaptive, None),
        (ThinkingMode::Enabled, Some(Low)),
        (ThinkingMode::Adaptive, Some(High)),
        (ThinkingMode::Enabled, Some(Max)),
    ];
    let models = ["deepseek-flash", "deepseek-v4-flash", "deepseek-v4-pro"];
    let (url, captured) = server(vec![(200, completed()); options.len() * models.len()]).await;
    for model in models {
        for (thinking, effort) in options {
            let mut request = ChatRequest::new(model)
                .with_message(ChatMessage::user("public test"))
                .with_thinking(thinking);
            request.reasoning_effort = effort;
            assert_completed(&run(&provider("deepseek", &url, model), request).await);
        }
    }
    let requests = captured.await.unwrap();
    for batch in requests.chunks_exact(options.len()) {
        assert_eq!(batch[0].body["thinking"]["type"], "disabled");
        assert!(batch[0].body.get("reasoning_effort").is_none());
        for (index, effort) in ["max", "low", "high", "max"].into_iter().enumerate() {
            let body = &batch[index + 1].body;
            assert_eq!(body["thinking"]["type"], "enabled");
            assert_eq!(body["reasoning_effort"], effort);
            assert_eq!(body["stream_options"]["include_usage"], true);
        }
    }
}

#[tokio::test]
async fn independent_summary_wire_retains_its_own_reasoning_override() {
    use zk_llm::SummaryThinkingMode::{Low, Max, Off};
    let response = json!({"choices":[{"message":{"content":"summary"},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":11,"completion_tokens":2}})
    .to_string();
    let (url, captured) = server(vec![(200, response); 3]).await;
    for (thinking, summary) in [
        (ThinkingMode::Enabled, Off),
        (ThinkingMode::Disabled, Low),
        (ThinkingMode::Disabled, Max),
    ] {
        let mut request = ChatRequest::new("deepseek-flash")
            .with_message(ChatMessage::user("public summary test"))
            .with_thinking(thinking);
        request.summary_thinking = Some(summary);
        assert_completed(&run(&provider("deepseek", &url, "deepseek-flash"), request).await);
    }
    let requests = captured.await.unwrap();
    assert_eq!(requests[0].body["thinking"]["type"], "disabled");
    assert!(requests[0].body.get("reasoning_effort").is_none());
    for (index, effort) in ["low", "max"].into_iter().enumerate() {
        assert_eq!(requests[index + 1].body["thinking"]["type"], "enabled");
        assert_eq!(requests[index + 1].body["reasoning_effort"], effort);
    }
    for request in requests {
        assert_eq!(request.body["stream"], false);
        assert!(request.body.get("stream_options").is_none());
    }
}

#[tokio::test]
async fn qwen_disabled_is_explicit_and_glm_disabled_never_opens_http() {
    let models = [
        "qwen3.6-max",
        "qwen3.7-plus",
        "qwen3.8-max-0902",
        "qwen3.8-flash",
    ];
    let (url, captured) = server(vec![(200, completed()); models.len()]).await;
    for model in models {
        assert_completed(
            &run(
                &provider("dashscope", &url, model),
                ChatRequest::new(model)
                    .with_max_tokens(512)
                    .with_message(ChatMessage::user("public test"))
                    .with_thinking(ThinkingMode::Disabled),
            )
            .await,
        );
    }
    for request in captured.await.unwrap() {
        assert_eq!(request.body["enable_thinking"], false);
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    for (name, model) in [
        ("zhipu", "glm-5.3"),
        ("zhipu", "glm-5.3-flash"),
        ("dashscope-token-plan", "bailian/glm-5.3"),
    ] {
        for summary in [None, Some(zk_llm::SummaryThinkingMode::Off)] {
            let mut request = ChatRequest::new(model).with_thinking(ThinkingMode::Disabled);
            request.summary_thinking = summary;
            let result = provider(name, &url, model).chat_stream(request, CancellationToken::new());
            assert!(
                matches!(result, Err(zk_llm::ProviderError::Preflight { message })
                if message.starts_with("UNSUPPORTED_THINKING_DISABLED:"))
            );
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err(),
        "unsupported thinking mode must fail before opening any HTTP connection"
    );
}

#[tokio::test]
async fn openrouter_thinking_switch_survives_provider_specific_request_mapping() {
    let models = [
        "openrouter/openai/gpt-6-astra",
        "openrouter/anthropic/claude-fable-5.1",
    ];
    let (url, captured) = server(vec![(200, completed()); 6]).await;
    for model in models {
        for thinking in [
            ThinkingMode::Disabled,
            ThinkingMode::Adaptive,
            ThinkingMode::Enabled,
        ] {
            let mut request = ChatRequest::new(model)
                .with_message(ChatMessage::user("public test"))
                .with_thinking(thinking);
            if thinking == ThinkingMode::Enabled {
                request.reasoning_effort = Some(zk_llm::ReasoningEffort::Max);
            }
            assert_completed(&run(&provider("openrouter", &url, model), request).await);
        }
    }
    for batch in captured.await.unwrap().chunks_exact(3) {
        assert_eq!(batch[0].body["reasoning"], json!({"enabled":false}));
        for request in &batch[1..] {
            assert_eq!(
                request.body["reasoning"],
                json!({"effort":"max","exclude":false})
            );
            assert!(request.body.get("reasoning_effort").is_none());
        }
        for request in batch {
            assert_eq!(request.body["provider"]["require_parameters"], true);
        }
    }
}

#[tokio::test]
async fn direct_openai_respects_supported_disabled_and_rejects_forced_reasoning() {
    let (url, captured) = server(vec![(200, completed()); 3]).await;
    for (model, thinking) in [
        ("gpt-5.6-sol", ThinkingMode::Disabled),
        ("gpt-5.6-sol", ThinkingMode::Adaptive),
        ("gpt-6-astra", ThinkingMode::Adaptive),
    ] {
        assert_completed(
            &run(
                &provider("openai", &url, model),
                ChatRequest::new(model)
                    .with_max_tokens(512)
                    .with_message(ChatMessage::user("public test"))
                    .with_thinking(thinking),
            )
            .await,
        );
    }
    let requests = captured.await.unwrap();
    assert_eq!(requests[0].body["reasoning_effort"], "none");
    for request in &requests[1..] {
        assert_eq!(request.body["reasoning_effort"], "max");
    }
    for request in &requests {
        assert!(request.body.get("reasoning").is_none());
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let direct = provider("openai", &url, "gpt-6-astra");
    let request = ChatRequest::new("gpt-6-astra").with_thinking(ThinkingMode::Disabled);
    assert!(matches!(
        direct.chat_stream(request, CancellationToken::new()),
        Err(zk_llm::ProviderError::Preflight { message })
            if message.starts_with("UNSUPPORTED_THINKING_DISABLED:")
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err(),
        "known forced reasoning must fail before opening any HTTP connection"
    );
}

#[tokio::test]
async fn current_chat_routes_keep_channels_and_mandatory_reasoning_separate() {
    let cases = [
        ("minimax", "MiniMax-M4", "MiniMax-M4"),
        (
            "minimax-token-plan",
            "minimax-plan/MiniMax-M4",
            "MiniMax-M4",
        ),
        ("dashscope", "dashscope/qwen4-max", "qwen4-max"),
        ("openai-compat", "dashscope/qwen4-max", "qwen4-max"),
        ("dashscope-token-plan", "qwen4-max", "qwen4-max"),
        (
            "openrouter",
            "openrouter/anthropic/claude-fable-5.2",
            "anthropic/claude-fable-5.2",
        ),
        ("zhipu", "glm-5.4", "glm-5.4"),
        ("dashscope-token-plan", "bailian/glm-5.4", "glm-5.4"),
    ];
    let (url, captured) = server(vec![(200, completed()); cases.len()]).await;
    for (name, model, _) in cases {
        let request = continuation(model, ThinkingMode::Disabled).with_max_tokens(65_536);
        assert_completed(&run(&provider(name, &url, model), request).await);
    }
    for (request, (name, _, wire)) in captured.await.unwrap().into_iter().zip(cases) {
        let body = request.body;
        assert_eq!(body["model"], wire);
        assert_eq!(body["messages"][2]["tool_call_id"], "call-add");
        assert_eq!(body["max_tokens"], 65_536);
        match wire {
            "MiniMax-M4" => {
                assert_eq!(
                    body["messages"][1]["reasoning_content"],
                    "Use the addition result"
                );
                assert_eq!(body["reasoning_effort"], "max");
                assert!(body.get("thinking").is_none());
            }
            "qwen4-max" => assert_eq!(body["enable_thinking"], false),
            "glm-5.4" if name == "zhipu" => {
                assert_eq!(
                    body["thinking"],
                    json!({"type":"enabled","clear_thinking":false})
                );
                assert_eq!(body["tool_stream"], true);
            }
            "glm-5.4" => assert_eq!(body["enable_thinking"], true),
            _ => {
                assert_eq!(body["reasoning"], json!({"effort":"max","exclude":false}));
                assert_eq!(body["provider"]["require_parameters"], true);
            }
        }
    }
}

#[tokio::test]
async fn direct_astra_prefix_and_gateway_effort_follow_actual_responses_routes() {
    let cases = [
        ("openai", "gpt-6.3-astra", "max", "max"),
        ("zenmux", "openai/gpt-6.3-astra", "xhigh", "low"),
        ("zenmux", "google/gemini-4-neon", "high", "none"),
        ("zenmux", "x-ai/grok-4.7", "high", "none"),
        ("zenmux", "meta/muse-wonder-1.0", "high", "none"),
    ];
    let terminal = json!({"type":"response.completed","response":{"output":[
        {"type":"reasoning","encrypted_content":"sealed"},
        {"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}
    ],"usage":{"input_tokens":20,"output_tokens":3,"input_tokens_details":{"cached_tokens":15}}}});
    let (url, captured) = server(vec![
        (200, format!("data: {terminal}\n\n"));
        cases.len() * 2
    ])
    .await;
    for (name, model, _, _) in cases {
        for mode in [ThinkingMode::Adaptive, ThinkingMode::Disabled] {
            let request = continuation(model, mode)
                .with_system_prompt(Some("stable".into()))
                .with_max_tokens(65_536);
            let events = run(&provider(name, &url, model), request).await;
            assert_completed(&events);
            assert!(
                matches!(events.last(),Some(ProviderEvent::Finish{usage:Some(usage),..}) if usage.input_tokens==20 && usage.cache_read_reported && usage.cache_read_input_tokens==15)
            );
        }
    }
    for (batch, (name, model, enabled, disabled)) in
        captured.await.unwrap().chunks_exact(2).zip(cases)
    {
        for (request, effort) in batch.iter().zip([enabled, disabled]) {
            assert!(request.headers.starts_with("POST /v1/responses "));
            let body = &request.body;
            assert_eq!(body["model"], model);
            assert_eq!(body["store"], false);
            assert_eq!(body["reasoning"]["effort"], effort);
            assert_eq!(body["max_output_tokens"], 65_536);
            assert_eq!(
                body["input"].as_array().unwrap().last().unwrap()["call_id"],
                "call-add"
            );
            if name == "openai" {
                assert!(body.get("instructions").is_none());
                assert_eq!(
                    body["input"][0],
                    json!({"type":"message","role":"developer","content":[{"type":"input_text","text":"stable"}]})
                );
                assert_eq!(body["reasoning"]["summary"], "auto");
            } else {
                assert_eq!(body["instructions"], "stable");
                assert_eq!(body["input"][0]["role"], "user");
            }
        }
    }
}

fn claude_signed() -> String {
    let start = json!({"choices":[{"delta":{
        "reasoning":"shown once",
        "reasoning_details":[{"type":"reasoning.text","index":0,"text":"shown once","signature":"signed-"}]
    }}]});
    let tail = json!({"choices":[{"delta":{
        "reasoning_details":[{"index":0,"signature":"state"}],
        "tool_calls":[{"index":0,"id":"call-add","type":"function","function":{"name":"add","arguments":"{\"b\":3,\"a\":2}"}}]
    },"finish_reason":"tool_calls"}]});
    let usage = json!({"choices":[],"usage":{"prompt_tokens":50,"completion_tokens":10,"prompt_tokens_details":{
        "cached_tokens":20,"cacheCreationInputTokens":5,"cache_write_tokens":0,"ephemeral_1h_input_tokens":2}}});
    format!(": heartbeat\r\ndata: {start}\r\n\r\ndata: {tail}\n\ndata: {usage}\n\ndata: [DONE]\n\n")
}

#[tokio::test]
async fn claude_validates_signed_tools_before_replaying_and_resets_on_prefix_changes() {
    const MODEL: &str = "anthropic/claude-fable-5.2";
    let mut responses = vec![(200, completed()); 7];
    responses[0] = (200, claude_signed());
    let (url, captured) = server(responses).await;
    let other_endpoint = provider("zenmux", &format!("{url}/other"), MODEL);
    let provider = provider("zenmux", &url, MODEL);
    let mut request = continuation(MODEL, ThinkingMode::Adaptive)
        .with_system_prompt(Some("instructions".into()))
        .with_max_tokens(4096);
    request.tools = vec![zk_llm::ToolSpec {
        name: "add".into(),
        description: "sum".into(),
        parameters: json!({"type":"object"}),
    }];
    let mut first = request.clone();
    first.messages.truncate(1);
    let events = run(&provider, first).await;
    assert!(
        matches!(events.last(),Some(ProviderEvent::Finish{finish_reason:FinishReason::ToolUse,usage:Some(u)}) if u.input_tokens==75 && u.cache_long_write_tokens==2),
        "{events:?}"
    );
    assert_eq!(events.iter().filter(|event|matches!(event,ProviderEvent::ThinkingDelta{thinking} if thinking=="shown once")).count(),1);
    let state = events
        .iter()
        .find_map(|event| match event {
            ProviderEvent::ResponseState { state } => Some(state.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        state.output[0]["reasoning_details"][0]["signature"],
        "signed-state"
    );
    assert!(!state.output[0].to_string().contains("synthetic-test-key"));
    request.messages[1].provider_state = Some(state);
    request.messages.push(ChatMessage::user("next"));
    request.messages.push(ChatMessage::user("last"));
    assert_completed(&run(&provider, request.clone()).await);
    let rotated = OpenAiCompatProvider::with_client(
        ProviderConfig::new(
            "zenmux",
            &url,
            ApiKey::new("rotated-key"),
            MODEL,
            vec![MODEL.into()],
        ),
        reqwest::Client::builder().no_proxy().build().unwrap(),
    );
    assert_completed(&run(&rotated, request.clone()).await);
    assert_completed(&run(&other_endpoint, request.clone()).await);
    let mut modified = request.clone();
    modified.messages[1].provider_state.as_mut().unwrap().output[0]["reasoning_details"][0]["signature"] =
        json!("modified-signature");
    assert_completed(&run(&provider, modified).await);
    let mut changed = request.clone();
    changed.messages[0].content = "different history".into();
    assert_completed(&run(&provider, changed).await);
    request.messages[1].tool_calls[0].arguments = r#"{"a":3,"b":2}"#.into();
    assert_completed(&run(&provider, request).await);
    let requests = captured.await.unwrap();
    let replay = &requests[1].body;
    assert_eq!(
        replay["messages"][2]["reasoning_details"][0]["signature"],
        "signed-state"
    );
    assert!(replay["messages"][2].get("reasoning_content").is_none());
    assert_eq!(replay["tools"][0]["cache_control"]["type"], "ephemeral");
    for i in [0, 4, 5] {
        assert_eq!(
            replay["messages"][i]["content"][0]["cache_control"]["type"],
            "ephemeral"
        );
    }
    assert!(
        replay["messages"][1]["content"][0]
            .get("cache_control")
            .is_none()
    );
    for reset in &requests[2..] {
        assert!(reset.body["messages"][2].get("reasoning_details").is_none());
        assert!(reset.body["messages"][2].get("reasoning_content").is_none());
        assert_eq!(reset.body["messages"][3]["tool_call_id"], "call-add");
    }
}

#[tokio::test]
async fn claude_intermediate_counts_do_not_become_a_final_usage_snapshot() {
    let frame = json!({"choices":[{"delta":{"content":"OK"}}],
        "usage":{"prompt_tokens":10,"completion_tokens":1}});
    let stop = json!({"choices":[{"finish_reason":"stop"}]});
    let body = format!("data: {frame}\n\ndata: {stop}\n\ndata: [DONE]\n\n");
    let (url, captured) = server(vec![(200, body)]).await;
    let model = "anthropic/claude-opus-5.5";
    let events = run(&provider("zenmux", &url, model), ChatRequest::new(model)).await;
    assert!(
        matches!(events.first(), Some(ProviderEvent::PartialUsage { usage }) if usage.input_tokens == 10)
    );
    assert!(matches!(
        events.last(),
        Some(ProviderEvent::Finish { usage: None, .. })
    ));
    captured.await.unwrap();
}

#[tokio::test]
async fn claude_rejects_partial_sse_unsigned_reasoning_and_invalid_tools() {
    let signed = claude_signed();
    let bodies = [
        signed
            .replace("signed-", "")
            .replace("\"signature\":\"state\"", "\"signature\":\"\""),
        signed.replace(
            "\"finish_reason\":\"tool_calls\"",
            "\"finish_reason\":\"length\"",
        ),
        signed.replace(
            "\"signature\":\"state\"",
            "\"type\":\"conflict\",\"signature\":\"state\"",
        ),
        signed.replace(
            "data: [DONE]\n\n",
            "data: {\"error\":{\"message\":\"quota\"}}\n\n",
        ),
        signed.replace("data: [DONE]\n\n", "data: {"),
    ];
    let (url, captured) = server(bodies.into_iter().map(|body| (200, body)).collect()).await;
    let model = "anthropic/claude-opus-5.5";
    let provider = provider("zenmux", &url, model);
    for index in 0..5 {
        let events = run(&provider, ChatRequest::new(model)).await;
        assert!(
            matches!(events.last(), Some(ProviderEvent::Error { .. })),
            "case {index} {events:?}"
        );
        assert!(!events.iter().any(|event| matches!(
            event,
            ProviderEvent::Finish { .. }
                | ProviderEvent::ResponseState { .. }
                | ProviderEvent::ToolUseStart { .. }
        )));
    }
    captured.await.unwrap();
}
