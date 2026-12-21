//! Local protocol and diagnostic isolation tests; no external provider calls.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;
use tracing::instrument::WithSubscriber;

use super::*;
use crate::ledger::{LlmCallFinished, LlmCallObserver, LlmCallStarted, LlmExecutionAttribution};

#[derive(Clone, Default)]
struct Capture {
    events: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
    attempted: Arc<AtomicUsize>,
    disabled: bool,
    panic_on_event: bool,
}

struct Fields(BTreeMap<String, String>);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }
}

impl tracing::Subscriber for Capture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        !self.disabled
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields(BTreeMap::new());
        event.record(&mut fields);
        if fields
            .0
            .get("message")
            .is_some_and(|message| message == "OpenAI stream tail marker observed")
        {
            self.attempted.fetch_add(1, Ordering::SeqCst);
            assert!(!self.panic_on_event, "fixture diagnostic subscriber failed");
            self.events.lock().unwrap().push(fields.0);
        }
    }
}

fn text_frame(text: &str, finish: Option<&str>) -> String {
    format!(
        "data: {}\n\n",
        json!({"choices":[{"delta":{"content":text},"finish_reason":finish}]})
    )
}

async fn parse_frames(frames: Vec<String>, done: bool, capture: Capture) -> Vec<ProviderEvent> {
    async move {
        let mut chunks: Vec<_> = frames
            .into_iter()
            .map(|text| Ok(Bytes::from(text)))
            .collect();
        if done {
            chunks.push(Ok(Bytes::from_static(b"data: [DONE]\n\n")));
        }
        sse_event_stream(futures::stream::iter(chunks), CancellationToken::new())
            .collect()
            .await
    }
    .with_subscriber(capture)
    .await
}

#[tokio::test]
async fn tail_diagnostic_cross_delta_done_and_eof_preserve_every_event() {
    for done in [false, true] {
        for finish in ["stop", "end_turn"] {
            let capture = Capture::default();
            let frames = vec![
                text_frame("private reply\n...(content ", None),
                text_frame("truncated)", None),
                text_frame(&format!("\n{}", " ".repeat(4096)), Some(finish)),
            ];
            let expected = parse_frames(
                frames.clone(),
                done,
                Capture {
                    disabled: true,
                    ..Capture::default()
                },
            )
            .await;
            let actual = parse_frames(frames, done, capture.clone()).await;
            assert_eq!(actual, expected);
            let events = capture.events.lock().unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0]["end"], if done { "done" } else { "eof" });
            assert_eq!(events[0]["raw_finish_reason"], finish);
            assert_eq!(
                events[0]["text_chars"],
                ("private reply\n...(content truncated)".chars().count() + 4097).to_string()
            );
            let log = format!("{:?}", events[0]);
            assert!(!log.contains("private reply") && !log.contains("...(content truncated)"));
            assert!(
                !events[0].contains_key("call_id"),
                "direct parser cannot invent a ledger ID"
            );
        }
    }
}

#[tokio::test]
async fn tail_diagnostic_rejects_unterminated_done_without_success_marker() {
    let capture = Capture::default();
    let frames = vec![
        text_frame("reply ...(content truncated)", Some("stop")),
        "data: [DONE]".to_owned(),
    ];
    let expected = parse_frames(
        frames.clone(),
        false,
        Capture {
            disabled: true,
            ..Capture::default()
        },
    )
    .await;
    assert_eq!(parse_frames(frames, false, capture.clone()).await, expected);
    assert!(
        matches!(expected.last(), Some(ProviderEvent::Error { error })
        if error.diagnostic_code() == "MODEL_RESPONSE_INTERRUPTED")
    );
    assert!(capture.events.lock().unwrap().is_empty());
}

#[tokio::test]
async fn tail_diagnostic_negative_cases_and_cancellation_do_not_warn() {
    let cases = [
        vec![text_frame("ordinary reply", Some("stop"))],
        vec![
            text_frame("...(con", None),
            text_frame("\n", None),
            text_frame("tent truncated)", Some("stop")),
        ],
        vec![
            text_frame("...(content truncated)", None),
            text_frame(" continued", Some("stop")),
        ],
        vec![text_frame("[content truncated by system]", Some("stop"))],
        vec![text_frame("...(content truncated)", Some("tool_calls"))],
        vec![text_frame("...(content truncated)", Some("length"))],
        vec![text_frame(
            "...(content truncated)",
            Some("private-finish\nforged-log"),
        )],
        vec![text_frame("...(content truncated)\u{a0}", Some("stop"))],
        vec![text_frame("...(content truncated)", None)],
        vec![
            text_frame("...(content truncated)", Some("stop")),
            "data: {broken\n\n".into(),
        ],
    ];
    for frames in cases {
        let capture = Capture::default();
        let _ = parse_frames(frames, true, capture.clone()).await;
        assert!(capture.events.lock().unwrap().is_empty());
    }
    let capture = Capture::default();
    async {
        let cancel = CancellationToken::new();
        let source = futures::stream::iter([Ok(Bytes::from(text_frame(
            "...(content truncated)",
            Some("stop"),
        )))]);
        let stream = sse_event_stream(source, cancel.clone());
        futures::pin_mut!(stream);
        assert!(matches!(
            stream.next().await,
            Some(ProviderEvent::TextDelta { .. })
        ));
        cancel.cancel();
        assert!(stream.next().await.is_none());
    }
    .with_subscriber(capture.clone())
    .await;
    assert!(capture.events.lock().unwrap().is_empty());
}

#[tokio::test]
async fn tail_diagnostic_disabled_or_panicking_subscriber_cannot_change_completion() {
    let frames = vec![text_frame(
        "secret reply ...(content truncated)",
        Some("stop"),
    )];
    let disabled = Capture {
        disabled: true,
        ..Capture::default()
    };
    let expected = parse_frames(frames.clone(), true, disabled.clone()).await;
    assert_eq!(disabled.attempted.load(Ordering::SeqCst), 0);
    let failing = Capture {
        panic_on_event: true,
        ..Capture::default()
    };
    let actual = parse_frames(frames, true, failing.clone()).await;
    assert_eq!(actual, expected);
    assert_eq!(failing.attempted.load(Ordering::SeqCst), 1);
}

#[test]
fn tail_diagnostic_buffers_and_upstream_identity_are_bounded() {
    tracing::subscriber::with_default(Capture::default(), || {
        let mut diagnostic = StreamTailDiagnostic::enabled().unwrap();
        diagnostic.observe_text(&"秘密".repeat(20_000));
        diagnostic.observe_text(&" ".repeat(20_000));
        assert_eq!(diagnostic.tail.len(), 64);
        assert_eq!(diagnostic.whitespace.len(), 64);
        diagnostic.observe_text("...(content truncated)");
        assert_eq!(diagnostic.tail.len(), 64);
        assert!(diagnostic.whitespace.is_empty());
    });
    let mut headers = reqwest::header::HeaderMap::new();
    let raw = format!("upstream/\t injected {}", "x".repeat(140));
    headers.insert("x-request-id", raw.parse().unwrap());
    headers.insert("x-trace-id", "fallback".parse().unwrap());
    let safe = safe_upstream_request_id(&headers).unwrap();
    assert_eq!(safe.len(), 128);
    assert!(safe.starts_with("upstream___injected_"));
    assert!(!safe.contains(['\t', '\n', '/']));
    headers.remove("x-request-id");
    assert_eq!(
        safe_upstream_request_id(&headers).as_deref(),
        Some("fallback")
    );
}

/// Records real registry start/finish callbacks; deliberately not a budget-policy mock.
#[derive(Debug, Default)]
struct Observer {
    started: Mutex<Vec<LlmCallStarted>>,
    finished: Mutex<Vec<LlmCallFinished>>,
}

impl LlmCallObserver for Observer {
    fn call_started(&self, call: LlmCallStarted) -> BoxFuture<'static, Result<(), String>> {
        self.started.lock().unwrap().push(call);
        Box::pin(async { Ok(()) })
    }
    fn call_finished(&self, call: LlmCallFinished) -> BoxFuture<'static, Result<(), String>> {
        self.finished.lock().unwrap().push(call);
        Box::pin(async { Ok(()) })
    }
}

async fn start_retry_fixture() -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for index in 0..3 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 8192];
            let _ = socket.read(&mut request).await.unwrap();
            let (status, body) = if index == 0 {
                (
                    "503 Service Unavailable",
                    "{\"error\":{\"message\":\"fixture unavailable\"}}".to_owned(),
                )
            } else {
                (
                    "200 OK",
                    format!(
                        "{}data: {{\"choices\":[],\"usage\":{{\"prompt_tokens\":2,\"completion_tokens\":3}}}}\n\ndata: [DONE]\n\n",
                        text_frame("private reply ...(content truncated)", Some("stop"))
                    ),
                )
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nx-request-id: fixture/{index}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    (address, server)
}

#[tokio::test]
async fn tail_diagnostic_http_retries_and_parallel_requests_use_original_observer_ids() {
    let (address, server) = start_retry_fixture().await;
    let provider = OpenAiCompatProvider::with_client(
        crate::config::ProviderConfig::new(
            "fixture",
            format!("http://{address}"),
            crate::ApiKey::new("fixture-key"),
            "qwen3.8-flash",
            vec!["qwen3.8-flash".into()],
        ),
        reqwest::Client::builder().no_proxy().build().unwrap(),
    );
    let mut registry = crate::registry::ProviderRegistry::new();
    registry.register("fixture", Arc::new(provider), vec!["qwen3.8-flash".into()]);
    let registry = registry.with_retry_policy(crate::retry::RetryPolicy::immediate(2));
    let observer = Arc::new(Observer::default());
    let capture = Capture::default();
    let request = |run| {
        ChatRequest::new("qwen3.8-flash").with_execution(
            LlmExecutionAttribution::new(run, run, "conversation"),
            observer.clone(),
        )
    };
    let (first, second) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        async {
            let first = registry
                .chat_stream(request("run-1"), CancellationToken::new())
                .unwrap();
            let second = registry
                .chat_stream(request("run-2"), CancellationToken::new())
                .unwrap();
            tokio::join!(first.collect::<Vec<_>>(), second.collect::<Vec<_>>())
        }
        .with_subscriber(capture.clone()),
    )
    .await
    .unwrap();
    for events in [first, second] {
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, ProviderEvent::Error { .. })),
            "fixture stream failed: {events:?}"
        );
        assert!(
            events
                .iter()
                .any(|event| matches!(event, ProviderEvent::Finish { .. }))
        );
    }
    tokio::time::timeout(std::time::Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    let started = observer.started.lock().unwrap();
    let finished = observer.finished.lock().unwrap();
    assert_eq!(started.len(), 3);
    assert_eq!(finished.len(), 3);
    let logs = capture.events.lock().unwrap();
    assert_eq!(logs.len(), 2);
    assert_ne!(logs[0]["call_id"], logs[1]["call_id"]);
    for log in logs.iter() {
        let call = started
            .iter()
            .find(|call| call.call_id == log["call_id"])
            .unwrap();
        let completion = finished
            .iter()
            .find(|done| done.call_id == call.call_id)
            .unwrap();
        assert_eq!(completion.status, crate::ledger::LlmCallStatus::Completed);
        assert!(completion.usage.is_some());
        assert!(log["upstream_request_id"].starts_with("fixture_"));
        assert!(!format!("{log:?}").contains("private reply"));
    }
    let retry = started
        .iter()
        .find(|call| json_route_reason(call) == "retry")
        .unwrap();
    let primary = started
        .iter()
        .find(|call| {
            call.attribution.run_id == retry.attribution.run_id
                && json_route_reason(call) == "primary"
        })
        .unwrap();
    assert_ne!(retry.call_id, primary.call_id);
    assert!(logs.iter().any(|log| log["call_id"] == retry.call_id));
    assert!(crate::registry::diagnostic_call_id().is_none());
}

fn json_route_reason(call: &LlmCallStarted) -> String {
    serde_json::from_str::<Value>(&call.route).unwrap()["reason"]
        .as_str()
        .unwrap()
        .to_owned()
}
