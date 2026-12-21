//! Explicit, bounded `DeepSeek` Search adapter. No chat history or model options enter the request.
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime};

use futures::future::BoxFuture;
use reqwest::{Client, Url, header::RETRY_AFTER};
use serde_json::{Value, json};
use zk_llm::ApiKey;
use zk_tools::web_search::normalize_result_url;
use zk_tools::{SearchBackend, SearchBackendError, SearchRequest, SearchResult};

use crate::demo_credentials::Catalog;
use crate::state::AppState;

const OFFICIAL: &str = "https://api.deepseek.com";
const LIMIT: usize = 2 * 1024 * 1024;

type Keys = Arc<RwLock<BTreeMap<String, String>>>;

pub(crate) struct DeepSeekSearch {
    endpoint: Url,
    client: Client,
    credentials: SearchCredentials,
}

enum SearchCredentials {
    Dedicated(ApiKey),
    Official {
        fallback: Option<ApiKey>,
        keys: Keys,
        policy: Option<Catalog>,
    },
}

fn unavailable() -> SearchBackendError {
    SearchBackendError::new(
        "WEB_SEARCH_UNAVAILABLE",
        "DeepSeek Search needs a valid endpoint and a search key",
    )
}

fn failure(reason: &str) -> SearchBackendError {
    SearchBackendError::new("WEB_SEARCH_BACKEND_ERROR", reason)
}

fn first_key(raw: &str, policy: Option<&Catalog>) -> Option<ApiKey> {
    raw.split(',')
        .map(str::trim)
        .find(|s| {
            !s.is_empty() && !policy.is_some_and(|p| p.contains_public_value_for_any_provider(s))
        })
        .map(ApiKey::new)
}

fn endpoint(base: &str) -> Result<Url, SearchBackendError> {
    let mut url = Url::parse(base.trim()).map_err(|_| unavailable())?;
    if url.scheme() != "https"
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(unavailable());
    }
    let prefix = url.path().trim_end_matches('/').trim_end_matches("/v1");
    url.set_path(&format!("{prefix}/v1/tools/search"));
    Ok(url)
}

fn delay(value: Option<&reqwest::header::HeaderValue>, attempt: usize) -> Option<Duration> {
    let local = Duration::from_millis(*[300, 900].get(attempt)?);
    let Some(value) = value else {
        return Some(local);
    };
    let header = value.to_str().ok()?.trim();
    let wait = if header.is_empty() {
        Duration::ZERO
    } else if header.bytes().all(|b| b.is_ascii_digit()) {
        Duration::from_secs(header.parse().ok()?)
    } else {
        httpdate::parse_http_date(header)
            .ok()?
            .duration_since(SystemTime::now())
            .unwrap_or_default()
    };
    (wait <= Duration::from_secs(30)).then_some(wait.max(local))
}

fn parse(bytes: &[u8], request: &SearchRequest) -> Result<Vec<SearchResult>, SearchBackendError> {
    let bad = || failure("invalid DeepSeek Search response");
    let data: Value = serde_json::from_slice(bytes).map_err(|_| bad())?;
    let rows = data["results"].as_array().ok_or_else(bad)?;
    let mut results = Vec::new();
    for row in rows {
        let text = |field: &str| row[field].as_str().unwrap_or_default().trim();
        let Some(url) = normalize_result_url(text("url")) else {
            continue;
        };
        let snippet = if text("summary").is_empty() {
            text("snippet")
        } else {
            text("summary")
        };
        results.push(SearchResult {
            title: text("title").chars().take(500).collect(),
            url,
            snippet: snippet.chars().take(1200).collect(),
            content: (request.include_content && !text("content").is_empty())
                .then(|| text("content").chars().take(3000).collect()),
            source: "deepseek-search".into(),
            rank: results.len() + 1,
        });
        if results.len() >= request.limit {
            break;
        }
    }
    if results.is_empty() && !rows.is_empty() {
        return Err(bad());
    }
    Ok(results)
}

impl DeepSeekSearch {
    pub(crate) fn configured(state: &AppState) -> Result<Self, SearchBackendError> {
        Self::configured_with(state, |key| std::env::var(key).ok())
    }

    fn configured_with(
        state: &AppState,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, SearchBackendError> {
        let var = |k: &str| lookup(k).filter(|s| !s.trim().is_empty());
        let url =
            endpoint(&var("WEB_SEARCH_DEEPSEEK_BASE_URL").unwrap_or_else(|| OFFICIAL.into()))?;
        let policy = if state.config.demo_credential_allowed {
            None
        } else {
            Some(
                crate::demo_credentials::load_catalog(&state.config.demo_credentials_path)
                    .map_err(|_| unavailable())?,
            )
        };
        let dedicated = var("WEB_SEARCH_DEEPSEEK_API_KEY")
            .map(|s| first_key(&s, policy.as_ref()).ok_or_else(unavailable))
            .transpose()?;
        // Do not even read chat credentials for custom endpoints.
        let credentials = if let Some(key) = dedicated {
            SearchCredentials::Dedicated(key)
        } else if url == endpoint(OFFICIAL)? {
            SearchCredentials::Official {
                fallback: var("LLM_PROVIDER_DEEPSEEK_API_KEY")
                    .and_then(|s| first_key(&s, policy.as_ref())),
                keys: state.llm_provider_keys_handle(),
                policy,
            }
        } else {
            return Err(unavailable());
        };
        Ok(Self {
            endpoint: url,
            client: Self::client()?,
            credentials,
        })
    }

    fn client() -> Result<Client, SearchBackendError> {
        let builder = Client::builder();
        #[cfg(test)]
        let builder = builder.no_proxy();
        builder
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(30))
            .timeout(Duration::from_secs(45))
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| unavailable())
    }

    fn key(&self) -> Result<ApiKey, SearchBackendError> {
        match &self.credentials {
            SearchCredentials::Dedicated(key) => Ok(key.clone()),
            SearchCredentials::Official {
                fallback,
                keys,
                policy,
            } => keys
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get("deepseek")
                .and_then(|s| first_key(s, policy.as_ref()))
                .or_else(|| fallback.clone())
                .ok_or_else(unavailable),
        }
    }

    async fn execute(
        &self,
        request: SearchRequest,
    ) -> Result<Vec<SearchResult>, SearchBackendError> {
        let key = self.key()?;
        let body = json!({"query":request.query,"count":request.limit,"need_content":request.include_content});
        for attempt in 0..3 {
            let mut response = self
                .client
                .post(self.endpoint.clone())
                .bearer_auth(key.expose())
                .json(&body)
                .send()
                .await
                .map_err(|_| failure("DeepSeek Search request failed"))?;
            let status = response.status().as_u16();
            if matches!(status, 408 | 429 | 500..=599)
                && let Some(pause) = delay(response.headers().get(RETRY_AFTER), attempt)
            {
                drop(response);
                tokio::time::sleep(pause).await;
                continue;
            }
            if !(200..300).contains(&status) {
                return Err(failure(&format!("DeepSeek Search HTTP {status}")));
            }
            let mut bytes = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| failure("incomplete DeepSeek Search response"))?
            {
                if chunk.len() > LIMIT - bytes.len() {
                    return Err(failure("DeepSeek Search response exceeds 2 MiB"));
                }
                bytes.extend_from_slice(&chunk);
            }
            return parse(&bytes, &request);
        }
        Err(failure("DeepSeek Search retries exhausted"))
    }
}

impl SearchBackend for DeepSeekSearch {
    fn supports_content(&self) -> bool {
        true
    }
    fn search(
        &self,
        request: SearchRequest,
    ) -> BoxFuture<'_, Result<Vec<SearchResult>, SearchBackendError>> {
        Box::pin(async move {
            tokio::time::timeout(Duration::from_mins(1), self.execute(request))
                .await
                .map_err(|_| failure("DeepSeek Search deadline reached"))?
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::post};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn key_endpoint_and_retry_rules() {
        assert_eq!(first_key(" , one,two", None).unwrap().expose(), "one");
        assert!(first_key(" , ,", None).is_none());
        assert_eq!(
            endpoint("https://api.deepseek.com/v1/").unwrap(),
            endpoint(OFFICIAL).unwrap()
        );
        for raw in [
            "http://example.com",
            "https://user@example.com",
            "https://example.com?q=1",
            "https://example.com/#test",
        ] {
            assert!(endpoint(raw).is_err());
        }
        assert_eq!(
            delay(Some(&"3".parse().unwrap()), 0),
            Some(Duration::from_secs(3))
        );
        assert!(delay(Some(&"31".parse().unwrap()), 0).is_none());
        assert!(delay(Some(&"later".parse().unwrap()), 0).is_none());
        assert!(delay(None, 2).is_none());
    }

    #[tokio::test]
    async fn filters_mixed_key_rings_before_selection_and_isolates_custom_endpoints() {
        let state = AppState::for_tests();
        let catalog =
            crate::demo_credentials::load_catalog(&state.config.demo_credentials_path).unwrap();
        let public = catalog.credentials().values().next().unwrap();
        let official = DeepSeekSearch::configured_with(&state, |name| match name {
            "WEB_SEARCH_DEEPSEEK_API_KEY" => Some("  ".into()),
            "LLM_PROVIDER_DEEPSEEK_API_KEY" => Some(format!("{public},env-private,env-other")),
            _ => None,
        })
        .unwrap();
        assert_eq!(official.key().unwrap().expose(), "env-private");
        state.replace_llm_provider_keys(BTreeMap::from([(
            "deepseek".to_owned(),
            format!("{public}, ,db-private,db-other"),
        )]));
        assert_eq!(official.key().unwrap().expose(), "db-private");
        state.replace_llm_provider_keys(BTreeMap::from([("deepseek".to_owned(), public.clone())]));
        assert_eq!(official.key().unwrap().expose(), "env-private");

        state
            .replace_llm_provider_keys(BTreeMap::from([("deepseek".to_owned(), "db-only".into())]));
        let custom = |dedicated: Option<String>| {
            DeepSeekSearch::configured_with(&state, |name| match name {
                "WEB_SEARCH_DEEPSEEK_BASE_URL" => {
                    Some("https://search.example.org/proxy/v1".into())
                }
                "WEB_SEARCH_DEEPSEEK_API_KEY" => dedicated.clone(),
                "LLM_PROVIDER_DEEPSEEK_API_KEY" => {
                    panic!("custom endpoint must not read a chat key")
                }
                _ => None,
            })
        };
        for dedicated in [
            None,
            Some("  ".into()),
            Some(" , , ".into()),
            Some(public.clone()),
        ] {
            assert!(custom(dedicated).is_err());
        }
        let backend = custom(Some(format!("{public},search-only,other"))).unwrap();
        assert_eq!(backend.key().unwrap().expose(), "search-only");
        assert!(matches!(
            backend.credentials,
            SearchCredentials::Dedicated(_)
        ));
    }

    #[test]
    fn invalid_provider_rows_neither_consume_the_limit_nor_count_as_empty_searches() {
        let request = SearchRequest {
            query: "rust".into(),
            limit: 1,
            include_content: false,
        };
        assert!(parse(br#"{"results":[]}"#, &request).unwrap().is_empty());
        for invalid in [
            r#"{"results":[null,{},{"url":42}]}"#,
            r#"{"results":[{"url":"not a URL"},{"url":"https://localhost./"}]}"#,
            r#"{"results":[{"url":"http://127.0.0.1/"},{"url":"https://user@example.org/"}]}"#,
            r#"{"results":[{"url":"file:///tmp/report"}]}"#,
        ] {
            assert_eq!(
                parse(invalid.as_bytes(), &request).unwrap_err().code,
                "WEB_SEARCH_BACKEND_ERROR"
            );
        }
        let rows = parse(
            br#"{"results":[
            {"url":"http://bad.localhost./"},{"url":"data:text/plain,x"},
            {"url":"https://example.org/valid#fragment"},{"url":"https://example.org/next"}
        ]}"#,
            &request,
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].rank, 1);
        assert_eq!(rows[0].url, "https://example.org/valid");
    }

    #[tokio::test]
    async fn sends_search_only_and_never_replays_ambiguous_responses() {
        let calls = Arc::new(AtomicUsize::new(0));
        let n = Arc::clone(&calls);
        let handler = move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
            let attempt = n.fetch_add(1, Ordering::SeqCst);
            async move {
                assert_eq!(headers["authorization"], "Bearer example");
                assert_eq!(body, json!({"query":"rust","count":2,"need_content":true}));
                match attempt {
                    0 => StatusCode::TOO_MANY_REQUESTS.into_response(),
                    1 => Json(json!({
                        "results":[{"url":"https://example.org","summary":"ok","content":"body"}]
                    }))
                    .into_response(),
                    2 => "not json".into_response(),
                    _ => (StatusCode::UNAUTHORIZED, "private error").into_response(),
                }
            }
        };
        let router = Router::new().route("/v1/tools/search", post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!(
            "http://{}/v1/tools/search",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let backend = DeepSeekSearch {
            endpoint: url,
            client: DeepSeekSearch::client().unwrap(),
            credentials: SearchCredentials::Dedicated(ApiKey::new("example")),
        };
        let mut request = SearchRequest {
            query: "rust".into(),
            limit: 2,
            include_content: true,
        };
        let rows = backend.search(request.clone()).await.unwrap();
        assert_eq!(rows[0].content.as_deref(), Some("body"));
        assert!(backend.search(request.clone()).await.is_err());
        let err = backend.search(request.clone()).await.unwrap_err();
        assert_eq!(err.message, "DeepSeek Search HTTP 401");
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        request.include_content = false;
        let rows = parse(
            br#"{"results":[{"url":"https://example.org","snippet":"fallback","content":"omit"}]}"#,
            &request,
        )
        .unwrap();
        assert_eq!(rows[0].snippet, "fallback");
        assert!(rows[0].content.is_none());
        server.abort();
    }
}
