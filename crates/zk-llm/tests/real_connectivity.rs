//! 真实连通验证（默认 `#[ignore]`，人工运行）。
//!
//! 密钥从环境变量注入。显式执行 Moonshot 用例要求
//! 配置凭据，其他渠道未配置密钥时跳过。常规 CI 不运行这些网络测试。
//!
//! 运行示例（在 zkcode 根目录）：
//! ```bash
//! ZK_REFERENCE_ENV=/path/to/.env sh scripts/parity/run-kimi-smoke.sh
//! ```
//!
//! 模型名可用 `ZK_REAL_<PROVIDER>_MODEL` 覆盖。Moonshot 默认使用 `kimi-k3.1-pro-highspeed`。

use std::time::Duration;

use futures::StreamExt;
use tokio_util::sync::CancellationToken;
use zk_llm::{
    ApiKey, ChatMessage, ChatProvider, ChatRequest, OpenAiCompatProvider, ProviderConfig,
    ProviderEvent,
};

/// 单次真实流式对话的事件统计（不含任何密钥 / 敏感字段）。
#[derive(Default, Debug)]
struct Tally {
    text_deltas: usize,
    text_len: usize,
    thinking_deltas: usize,
    tool_starts: usize,
    finish: Option<String>,
    error: Option<String>,
}

/// 驱动一次真实流式请求并汇总事件（K3.1 Pro 系列 90 秒，其他模型 30 秒）。
async fn drive(provider: &dyn ChatProvider, model: &str) -> Tally {
    let moonshot = provider.provider_name() == "moonshot";
    let is_kimi_pro = moonshot && matches!(model, "kimi-k3.1-pro-highspeed" | "kimi-k3.1-pro");
    let request = ChatRequest::new(model)
        .with_system_prompt(Some("You are terse.".to_owned()))
        .with_message(ChatMessage::user("Reply with exactly one word: pong"))
        .with_max_tokens(if is_kimi_pro { 2048 } else { 32 });
    let cancel = CancellationToken::new();
    let mut tally = Tally::default();
    let stream = match provider.chat_stream(request, cancel) {
        Ok(stream) => stream,
        Err(err) => {
            tally.error = Some(format!("setup: {err}"));
            return tally;
        }
    };
    let mut stream = stream;
    let timeout_secs = if is_kimi_pro { 90 } else { 30 };
    let deadline = tokio::time::sleep(Duration::from_secs(timeout_secs));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            () = &mut deadline => {
                tally.error.get_or_insert_with(|| format!("timeout after {timeout_secs}s"));
                break;
            }
            next = stream.next() => {
                let Some(event) = next else { break };
                match event {
                    ProviderEvent::TextDelta { text } => {
                        tally.text_deltas += 1;
                        tally.text_len += text.len();
                    }
                    ProviderEvent::ThinkingDelta { .. } => tally.thinking_deltas += 1,
                    ProviderEvent::ToolUseStart { .. } => tally.tool_starts += 1,
                    ProviderEvent::ResponseState { .. } | ProviderEvent::ToolInputDelta { .. } | ProviderEvent::PartialUsage { .. } | ProviderEvent::UsageUpdate { .. } => {}
                    ProviderEvent::Finish { finish_reason, .. } => {
                        tally.finish = Some(finish_reason.as_str().to_owned());
                    }
                    ProviderEvent::Error { error } => {
                        tally.error = Some(if moonshot {
                            error.diagnostic_code().to_owned()
                        } else {
                            error.to_string()
                        });
                    }
                }
            }
        }
    }
    tally
}

/// 通用连通探针。Moonshot 真实冒烟要求凭据和模型 ID 非空。
async fn probe(name: &str, base_url: &str, key_env: &str, model_env: &str, default_model: &str) {
    let Ok(key) = std::env::var(key_env) else {
        assert_ne!(name, "moonshot", "missing required credential {key_env}");
        eprintln!("[skip] {name}: {key_env} not set");
        return;
    };
    if key.trim().is_empty() {
        assert_ne!(name, "moonshot", "missing required credential {key_env}");
        eprintln!("[skip] {name}: {key_env} is blank");
        return;
    }
    let model = std::env::var(model_env).unwrap_or_else(|_| default_model.to_owned());
    if name == "moonshot" {
        assert!(
            !key.contains(','),
            "use exactly one Moonshot key for this test"
        );
        assert!(!model.trim().is_empty(), "{model_env} must not be blank");
    }
    let config = ProviderConfig::new(
        name,
        base_url,
        ApiKey::new(key),
        model.clone(),
        vec![model.clone()],
    );
    let provider = OpenAiCompatProvider::new(config).expect("provider builds");
    let tally = drive(&provider, &model).await;
    eprintln!(
        "[{name}] model={model} text_deltas={} text_len={} thinking={} tool_starts={} finish={:?} error={:?}",
        tally.text_deltas,
        tally.text_len,
        tally.thinking_deltas,
        tally.tool_starts,
        tally.finish,
        tally.error
    );
    // 真实冒烟必须证明凭据、模型和流式响应均可用；provider 错误只能证明端点可达，
    // 不能作为成功结果。
    assert!(
        tally.error.is_none(),
        "{name}: provider returned an error: {:?}",
        tally.error
    );
    assert!(tally.text_deltas > 0, "{name}: response contained no text");
    if name == "moonshot" {
        assert_eq!(
            tally.finish.as_deref(),
            Some("end_turn"),
            "incomplete Moonshot response"
        );
    } else {
        assert!(
            tally.finish.is_some(),
            "{name}: stream ended without finish"
        );
    }
}

#[tokio::test]
#[ignore = "requires real LLM_PROVIDER_MOONSHOT_API_KEY"]
async fn moonshot_kimi_live() {
    probe(
        "moonshot",
        zk_llm::config::MOONSHOT_BASE_URL,
        "LLM_PROVIDER_MOONSHOT_API_KEY",
        "ZK_REAL_MOONSHOT_MODEL",
        "kimi-k3.1-pro-highspeed",
    )
    .await;
}

#[tokio::test]
#[ignore = "requires real LLM_PROVIDER_DEEPSEEK_API_KEY"]
async fn deepseek_live() {
    probe(
        "deepseek",
        zk_llm::config::DEEPSEEK_BASE_URL,
        "LLM_PROVIDER_DEEPSEEK_API_KEY",
        "ZK_REAL_DEEPSEEK_MODEL",
        "deepseek-flash",
    )
    .await;
}

#[tokio::test]
#[ignore = "requires real LLM_PROVIDER_DASHSCOPE_API_KEY"]
async fn dashscope_live() {
    probe(
        "dashscope",
        zk_llm::config::DASHSCOPE_BASE_URL,
        "LLM_PROVIDER_DASHSCOPE_API_KEY",
        "ZK_REAL_DASHSCOPE_MODEL",
        "dashscope/qwen4-max",
    )
    .await;
}

#[tokio::test]
#[ignore = "requires real LLM_PROVIDER_DASHSCOPE_TOKEN_PLAN_API_KEY"]
async fn dashscope_token_plan_live() {
    probe(
        "dashscope-token-plan",
        zk_llm::config::DASHSCOPE_TOKEN_PLAN_BASE_URL,
        "LLM_PROVIDER_DASHSCOPE_TOKEN_PLAN_API_KEY",
        "ZK_REAL_DASHSCOPE_TOKEN_PLAN_MODEL",
        "qwen4-max",
    )
    .await;
}
