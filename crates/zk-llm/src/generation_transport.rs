//! One-shot generation uploads. The registry can retry a proven connect failure,
//! but a potentially accepted request must not be replayed by the HTTP client.
use std::time::Duration;

use crate::ProviderError;
use http_body_util::BodyExt as _;
use tokio::sync::watch;
use tokio::time::Instant;

const CHUNK: usize = 64 * 1024;
const WRITE_TIMEOUT_ENV: &str = "LLM_HTTP_WRITETIMEOUTSECONDS";

fn timeout(raw: Option<&str>) -> Result<Duration, ProviderError> {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(Duration::from_secs(10));
    };
    raw.parse::<u32>()
        .ok()
        .filter(|v| *v > 0)
        .map(|seconds| Duration::from_secs(u64::from(seconds)))
        .ok_or_else(|| ProviderError::Config {
            message: format!("{WRITE_TIMEOUT_ENV} must be a positive number of seconds"),
        })
}

pub(crate) async fn send(
    client: &reqwest::Client,
    request: reqwest::Request,
) -> Result<reqwest::Response, ProviderError> {
    let idle = timeout(std::env::var(WRITE_TIMEOUT_ENV).ok().as_deref())?;
    send_with_timeout(client, request, idle).await
}

async fn send_with_timeout(
    client: &reqwest::Client,
    mut request: reqwest::Request,
    idle: Duration,
) -> Result<reqwest::Response, ProviderError> {
    // Both adapters build a complete JSON body. Take ownership of its bytes
    // without serializing a second time or copying a potentially large image.
    let body = request
        .body_mut()
        .take()
        .filter(|body| body.as_bytes().is_some())
        .ok_or_else(|| ProviderError::Config {
            message: "missing JSON request body".into(),
        })?;
    let mut bytes = body
        .collect()
        .await
        .map_err(ProviderError::from_transport)?
        .to_bytes();
    let len = bytes.len();
    let (upload, mut progress) = watch::channel((0, Instant::now()));
    let chunks = futures::stream::poll_fn(move |_| {
        if bytes.is_empty() {
            return std::task::Poll::Ready(None);
        }
        let chunk = bytes.split_to(bytes.len().min(CHUNK));
        upload.send_replace((len - bytes.len(), Instant::now()));
        std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(chunk)))
    });
    *request.body_mut() = Some(reqwest::Body::wrap_stream(chunks));
    request
        .headers_mut()
        .insert(reqwest::header::CONTENT_LENGTH, len.into());
    let start = Instant::now();
    crate::registry::observe_upload(len, &progress);
    let response = client.execute(request);
    tokio::pin!(response);
    let outcome = loop {
        let (sent, at) = *progress.borrow_and_update();
        // No write timer during connection setup or the response wait. The
        // transport can only report consumption of bytes, never upstream receipt.
        if sent == len {
            break response.await.map_err(ProviderError::from_transport);
        }
        tokio::select! {
            biased;
            result = &mut response => break result.map_err(ProviderError::from_transport),
            changed = progress.changed() => if changed.is_err() {
                break response.await.map_err(ProviderError::from_transport);
            },
            () = tokio::time::sleep_until(at + idle), if sent > 0 => {
                break Err(ProviderError::Stream { code:"GENERATION_WRITE_TIMEOUT".into(),
                    message:"generation upload stopped making progress".into() });
            }
        }
    };
    let sent = progress.borrow().0;
    // Once the HTTP client has consumed bytes we cannot prove the upstream
    // did not receive them. Enforce this here, before any protocol adapter or
    // fallback policy can interpret a transport error as safe to retry.
    let outcome = outcome.map_err(|error| match error {
        ProviderError::Connect { message } | ProviderError::Network { message } if sent > 0 => {
            ProviderError::Stream {
                code: "GENERATION_RESPONSE_INTERRUPTED".into(),
                message,
            }
        }
        other => other,
    });
    let status = outcome.as_ref().ok().map(|r| r.status().as_u16());
    if let Some(status) = status {
        crate::registry::observe_headers(status);
    }
    let _ = std::panic::catch_unwind(|| {
        tracing::debug!(
            call_id = ?crate::registry::diagnostic_call_id(),
            request_bytes = len, uploaded_bytes = sent, status,
            elapsed_ms = start.elapsed().as_millis(), write_timeout_ms = idle.as_millis(),
            "Generation HTTP request finished"
        );
    });
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn write_timeout_is_configurable_and_checked() {
        assert_eq!(timeout(None).unwrap(), Duration::from_secs(10));
        assert_eq!(timeout(Some("60")).unwrap(), Duration::from_mins(1));
        assert!(timeout(Some("0")).is_err());
        assert!(timeout(Some("invalid")).is_err());
    }

    #[tokio::test]
    async fn uploaded_request_without_response_headers_is_not_retryable_at_transport_boundary() {
        use tokio::io::AsyncReadExt as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = client
            .post(format!("http://{address}"))
            .body("payload")
            .build()
            .unwrap();
        let receiver = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut received = Vec::new();
            while !received.ends_with(b"payload") {
                assert!(socket.read_buf(&mut received).await.unwrap() > 0);
                assert!(received.len() < 8192);
            }
            drop(socket);
            listener.accept().await.unwrap();
            panic!("generation was replayed while waiting for headers");
        };
        let result = tokio::select! {
            result = send_with_timeout(&client,request,Duration::from_secs(1)) => result,
            () = receiver => unreachable!(),
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("stalled while waiting for headers"),
        };
        let error = result.unwrap_err();
        assert!(!error.is_retryable(), "{error:?}");
        assert!(
            matches!(error,ProviderError::Stream{code,..} if code=="GENERATION_RESPONSE_INTERRUPTED")
        );
    }

    #[tokio::test]
    async fn stalled_upload_fails_without_replay_or_retry() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = client
            .post(format!("http://{address}"))
            .body(vec![0u8; 16 * 1024 * 1024])
            .build()
            .unwrap();
        let receiver = async {
            let (_blocked, _) = listener.accept().await.unwrap();
            listener.accept().await.unwrap();
            panic!("unexpected replay");
        };
        let result = tokio::select! {
            result = send_with_timeout(&client,request,Duration::from_millis(80)) => result,
            () = receiver => unreachable!(),
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("upload stalled"),
        };
        let error = result.unwrap_err();
        assert!(!error.is_retryable());
        assert!(matches!(error,ProviderError::Stream{code,..} if code=="GENERATION_WRITE_TIMEOUT"));
    }
}
