//! Provider 配置与声明式目录——配置驱动的 endpoint / apiKey / model 三元组（D2），
//! 2.7 起扩展为 多渠道声明目录 + 环境变量扫描装配（D-P2-3）。
//!
//! # 声明目录（对照方案 §13-3 与旧 application.yml `llm.providers`）
//!
//! [`PROVIDER_CATALOG`] 逐条对齐旧 `LlmProvidersProperties` 的 per-provider
//! 段：`base-url` / `default-model` / `models`，外加两个新增维度——
//! [`CatalogEntry::protocol`]（`OpenAI` 兼容 vs `Anthropic` 原生，D-P2-3）与
//! [`CatalogEntry::in_default_catalog`]（是否进入 `GET /api/models` 的声明式
//! 聚合基线；`anthropic` 原生通道不进——该通道的模型面
//! 由环境变量给出）。
//!
//! # 环境变量约定（2.7 冻结）
//!
//! | 变量 | 语义 |
//! |---|---|
//! | `LLM_PROVIDER_<NAME>_API_KEY` | 密钥；**存在且非空**才注册该 provider（可逗号分隔多把 → 轮换环） |
//! | `LLM_PROVIDER_<NAME>_MODELS` | 模型清单（逗号分隔）；覆盖目录声明 |
//! | `LLM_PROVIDER_<NAME>_BASE_URL` | 覆盖目录 `base_url`（联调 / 私有网关） |
//! | `LLM_PROVIDER_<NAME>_DEFAULT_MODEL` | 覆盖目录默认模型 |
//! | `ZK_MODEL_FALLBACK_CHAIN` | 模型降级链（冒号分隔，如 `kimi-k3.1-pro-highspeed:dashscope/qwen4-max`） |
//!
//! `<NAME>` = provider 名大写、`-` 换 `_`（`dashscope-token-plan` →
//! `DASHSCOPE_TOKEN_PLAN`，与旧 `.env` 完全一致）。
//!
//! Phase 1 回退：不存在任何 `LLM_PROVIDER_*_API_KEY` 时
//! [`provider_configs_from_env`] 返回空列表，调用方（zk-server main）改以
//! `ZK_LLM_BASE_URL` + `ZK_LLM_API_KEY` 构建单 provider——行为与 S9 一致。

use crate::secret::{ApiKey, ApiKeyRing, KeySelectionStrategy};

/// `DashScope` `OpenAI` 兼容端点（application.yml `llm.providers.dashscope`）。
pub const DASHSCOPE_BASE_URL: &str = "https://dashscope.aliyuncs.com/compatible-mode/v1";
/// `DashScope` Token 套餐端点（`llm.providers.dashscope-token-plan`）。
pub const DASHSCOPE_TOKEN_PLAN_BASE_URL: &str =
    "https://token-plan.cn-beijing.maas.aliyuncs.com/compatible-mode/v1";
/// `DeepSeek` 官方端点。
pub const DEEPSEEK_BASE_URL: &str = "https://api.deepseek.com/v1";
/// Kimi Code subscription endpoint.
pub const KIMI_CODE_BASE_URL: &str = "https://api.kimi.com/coding/v1";
/// `OpenRouter` chat endpoint.
pub const OPENROUTER_BASE_URL: &str = "https://openrouter.ai/api/v1";
/// Moonshot direct endpoint.
pub const MOONSHOT_BASE_URL: &str = "https://api.moonshot.cn/v1";
/// 智谱（`GLM`）开放平台端点。
pub const ZHIPU_BASE_URL: &str = "https://open.bigmodel.cn/api/paas/v4";
/// `MiniMax` 官方端点。
pub const MINIMAX_BASE_URL: &str = "https://api.minimax.chat/v1";
/// `MiniMax` M Plan 订阅端点，使用独立凭据。
pub const MINIMAX_TOKEN_PLAN_BASE_URL: &str = "https://api.minimax.cn/v1";
/// `ZenMux` 聚合网关端点（`Anthropic` / `OpenAI` / `Gemini` 模型的 `OpenAI` 兼容出口）。
pub const ZENMUX_BASE_URL: &str = "https://zenmux.ai/api/v1";
/// `Anthropic` 原生 Messages API 端点（路径由 provider 自行补 `/v1/messages`）。
pub const ANTHROPIC_BASE_URL: &str = "https://api.anthropic.com";
/// `OpenAI` 官方 API 端点（`openai` 直连 `provider`）。
pub const OPENAI_BASE_URL: &str = "https://api.openai.com/v1";

/// provider 环境变量前缀（`LLM_PROVIDER_<NAME>_*`）。
pub const PROVIDER_ENV_PREFIX: &str = "LLM_PROVIDER_";
/// 模型降级链环境变量（冒号分隔，对照旧 `ModelDegradationChain` 的配置面）。
pub const FALLBACK_CHAIN_ENV: &str = "ZK_MODEL_FALLBACK_CHAIN";

/// provider 线协议（D-P2-3：`Anthropic` 原生与 `OpenAI` 兼容同期交付）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ProviderProtocol {
    /// `OpenAI` Chat Completions 兼容（`/chat/completions` + `Bearer` 认证）。
    #[default]
    OpenAiCompat,
    /// `Anthropic` 原生 Messages API（`/v1/messages` + `x-api-key` 认证）。
    AnthropicNative,
}

/// 单提供商配置（provider name → `base_url` / 密钥环 / model 三元组 + 协议）。
///
/// 形状对齐旧 `LlmProvidersProperties` 的 per-provider 段与 §13-3 配置矩阵；
/// 密钥以 [`ApiKeyRing`]（内含脱敏 [`ApiKey`]）持有，支持同 provider 多把
/// 密钥 round-robin（旧 `ApiKeyRotationManager` 语义）。
#[derive(Clone, Debug)]
pub struct ProviderConfig {
    /// 供应商标识（注册表键：`dashscope` / `openai` / `deepseek` 等）。
    pub name: String,
    /// base URL（尾斜杠 tolerated，请求时统一去除）。
    pub base_url: String,
    /// 脱敏密钥轮换环（环境变量注入，不落盘）。
    pub api_keys: ApiKeyRing,
    /// 默认模型。
    pub default_model: String,
    /// 可用模型列表（展示与路由索引用；请求侧以 `ChatRequest.model` 为准）。
    pub models: Vec<String>,
    /// 线协议（决定实例化哪种 Provider 实现）。
    pub protocol: ProviderProtocol,
}

impl ProviderConfig {
    /// 任意 `OpenAI` 兼容提供商配置（单密钥；签名与 S9 保持不变）。
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        base_url: impl Into<String>,
        api_key: ApiKey,
        default_model: impl Into<String>,
        models: Vec<String>,
    ) -> Self {
        Self::with_keys(
            name,
            base_url,
            ApiKeyRing::single(api_key),
            default_model,
            models,
        )
    }

    /// 以密钥环构造（多密钥轮换形态）。
    #[must_use]
    pub fn with_keys(
        name: impl Into<String>,
        base_url: impl Into<String>,
        api_keys: ApiKeyRing,
        default_model: impl Into<String>,
        models: Vec<String>,
    ) -> Self {
        Self {
            name: name.into(),
            base_url: base_url.into(),
            api_keys,
            default_model: default_model.into(),
            models,
            protocol: ProviderProtocol::OpenAiCompat,
        }
    }

    /// 设置线协议（链式）。
    #[must_use]
    pub fn with_protocol(mut self, protocol: ProviderProtocol) -> Self {
        self.protocol = protocol;
        self
    }

    /// `DashScope` 按量通道。
    #[must_use]
    pub fn dashscope(api_key: ApiKey) -> Self {
        Self::new(
            "dashscope",
            DASHSCOPE_BASE_URL,
            api_key,
            "dashscope/qwen4-max",
            vec!["dashscope/qwen4-max".into()],
        )
    }

    /// `OpenAI` 兼容回退通道（env `LLM_BASE_URL` / `LLM_API_KEY` /
    /// `LLM_DEFAULT_MODEL` / `LLM_MODELS` 的承接形态，§13-3 末行）。
    #[must_use]
    pub fn openai_fallback(
        base_url: impl Into<String>,
        api_key: ApiKey,
        default_model: impl Into<String>,
        models: Vec<String>,
    ) -> Self {
        Self::new("openai", base_url, api_key, default_model, models)
    }

    /// 取下一把可用密钥（round-robin + 跳过限流冷却）；未配置时 `None`。
    #[must_use]
    pub fn next_api_key(&self) -> Option<ApiKey> {
        self.api_keys.next_key()
    }

    /// 是否已配置至少一把密钥。
    #[must_use]
    pub fn has_api_key(&self) -> bool {
        !self.api_keys.is_empty()
    }
}

/// 声明目录条目（`'static` 常量表——不读环境、可在单测中逐条自证）。
#[derive(Clone, Copy, Debug)]
pub struct CatalogEntry {
    /// provider 名（注册表键 / 环境变量名词根）。
    pub name: &'static str,
    /// 目录声明的 base URL（可被 `LLM_PROVIDER_<NAME>_BASE_URL` 覆盖）。
    pub base_url: &'static str,
    /// 目录声明的默认模型。
    pub default_model: &'static str,
    /// 目录声明的模型清单（可被 `LLM_PROVIDER_<NAME>_MODELS` 覆盖）。
    pub models: &'static [&'static str],
    /// 线协议。
    pub protocol: ProviderProtocol,
    /// 是否进入 `GET /api/models` 的声明式模型聚合基线。
    pub in_default_catalog: bool,
}

/// Provider 声明目录，按声明顺序聚合模型。
///
/// `in_default_catalog = true` 的 `models` 并集构成
/// `GET /api/models` 的基线。原生 Anthropic 通道仅在配置密钥后展示。
pub const PROVIDER_CATALOG: &[CatalogEntry] = &[
    CatalogEntry {
        name: "dashscope-token-plan",
        base_url: DASHSCOPE_TOKEN_PLAN_BASE_URL,
        default_model: "deepseek-v4.1-flash",
        models: &["deepseek-v4.1-flash", "bailian/glm-5.4", "qwen4-max"],
        protocol: ProviderProtocol::OpenAiCompat,
        in_default_catalog: true,
    },
    CatalogEntry {
        name: "dashscope",
        base_url: DASHSCOPE_BASE_URL,
        default_model: "dashscope/qwen4-max",
        models: &["dashscope/qwen4-max"],
        protocol: ProviderProtocol::OpenAiCompat,
        in_default_catalog: true,
    },
    CatalogEntry {
        name: "deepseek",
        base_url: DEEPSEEK_BASE_URL,
        default_model: "deepseek-flash",
        models: &["deepseek-flash"],
        protocol: ProviderProtocol::OpenAiCompat,
        in_default_catalog: true,
    },
    CatalogEntry {
        name: "moonshot",
        base_url: MOONSHOT_BASE_URL,
        default_model: "kimi-k3.1-pro-highspeed",
        models: &["kimi-k3.1-pro-highspeed"],
        protocol: ProviderProtocol::OpenAiCompat,
        in_default_catalog: true,
    },
    CatalogEntry {
        name: "kimi-code",
        base_url: KIMI_CODE_BASE_URL,
        default_model: "k3.1-pro-highspeed",
        models: &["k3.1-pro-highspeed"],
        protocol: ProviderProtocol::OpenAiCompat,
        in_default_catalog: true,
    },
    CatalogEntry {
        name: "zhipu",
        base_url: ZHIPU_BASE_URL,
        default_model: "glm-5.4",
        models: &["glm-5.4"],
        protocol: ProviderProtocol::OpenAiCompat,
        in_default_catalog: true,
    },
    CatalogEntry {
        name: "minimax",
        base_url: MINIMAX_BASE_URL,
        default_model: "MiniMax-M4",
        models: &["MiniMax-M4"],
        protocol: ProviderProtocol::OpenAiCompat,
        in_default_catalog: true,
    },
    CatalogEntry {
        name: "minimax-token-plan",
        base_url: MINIMAX_TOKEN_PLAN_BASE_URL,
        default_model: "minimax-plan/MiniMax-M4",
        models: &["minimax-plan/MiniMax-M4"],
        protocol: ProviderProtocol::OpenAiCompat,
        in_default_catalog: true,
    },
    CatalogEntry {
        name: "openai",
        base_url: OPENAI_BASE_URL,
        default_model: "gpt-6.3-astra",
        models: &["gpt-6.3-astra"],
        protocol: ProviderProtocol::OpenAiCompat,
        in_default_catalog: true,
    },
    CatalogEntry {
        name: "openrouter",
        base_url: OPENROUTER_BASE_URL,
        default_model: "openrouter/anthropic/claude-fable-5.2",
        models: &["openrouter/anthropic/claude-fable-5.2"],
        protocol: ProviderProtocol::OpenAiCompat,
        in_default_catalog: true,
    },
    CatalogEntry {
        name: "zenmux",
        base_url: ZENMUX_BASE_URL,
        default_model: "anthropic/claude-fable-5.2",
        models: &[
            "anthropic/claude-fable-5.2",
            "anthropic/claude-opus-5.5",
            "anthropic/claude-sonnet-5.5",
            "anthropic/claude-haiku-5.5",
            "openai/gpt-6.3-astra",
            "google/gemini-4-neon",
            "x-ai/grok-4.7",
            "meta/muse-wonder-1.0",
        ],
        protocol: ProviderProtocol::OpenAiCompat,
        in_default_catalog: true,
    },
    CatalogEntry {
        name: "anthropic",
        base_url: ANTHROPIC_BASE_URL,
        default_model: "claude-sonnet-4-6",
        models: &[
            "claude-sonnet-4-6",
            "claude-3-7-sonnet-20250219",
            "claude-3-5-sonnet-20241022",
        ],
        protocol: ProviderProtocol::AnthropicNative,
        in_default_catalog: false,
    },
];

/// 多渠道默认模型；须结合已配置的渠道解析。
pub const DEFAULT_MODEL: &str = "deepseek-v4.1-flash";

/// Supported model tiers. A registered ID of the same name always wins.
pub const MODEL_TIERS: [&str; 3] = ["light", "standard", "premium"];

/// Match tier names case-insensitively without rewriting explicit model IDs.
#[must_use]
pub fn model_tier(model: &str) -> Option<&'static str> {
    MODEL_TIERS
        .into_iter()
        .find(|tier| tier.eq_ignore_ascii_case(model.trim()))
}

/// Local IDs disambiguate channels that share the same upstream model ID.
/// Use the same table for environment aliases, defaults and outbound requests.
const QUALIFIED_MODELS: &[(&str, &str, &str)] = &[
    ("dashscope", "dashscope/qwen4-max", "qwen4-max"),
    ("dashscope-token-plan", "bailian/glm-5.4", "glm-5.4"),
    (
        "minimax-token-plan",
        "minimax-plan/MiniMax-M4",
        "MiniMax-M4",
    ),
    (
        "openrouter",
        "openrouter/anthropic/claude-fable-5.2",
        "anthropic/claude-fable-5.2",
    ),
];

fn local_model(provider: &str, model: String) -> String {
    QUALIFIED_MODELS
        .iter()
        .find(|&&(name, _, wire)| name == provider && wire == model)
        .map_or(model, |&(_, local, _)| local.to_owned())
}

pub(crate) fn upstream_model<'a>(provider: &str, model: &'a str) -> &'a str {
    let provider = if provider == "openai-compat" {
        "dashscope"
    } else {
        provider
    };
    QUALIFIED_MODELS
        .iter()
        .find(|&&(name, local, _)| name == provider && local == model)
        .map_or(model, |&(_, _, wire)| wire)
}

/// Only retire exact IDs for built-in routes. Historical capability lookups
/// remain available to stored sessions and explicitly constructed test clients.
#[must_use]
pub fn retired_model(model: &str) -> bool {
    matches!(
        model,
        "qwen3.8-max"
            | "qwen3.8-flash"
            | "kimi-for-coding"
            | "glm-5.3-flash"
            | "openai/gpt-5.6-sol"
            | "qwen4-max-preview"
            | "qwen3.8-max-0902"
            | "glm-5.3"
            | "bailian/glm-5.3"
            | "gpt-6-astra"
            | "openai/gpt-6-astra"
            | "google/gemini-4-carbon"
    )
}

/// 按名查目录条目。
#[must_use]
pub fn catalog_entry(name: &str) -> Option<&'static CatalogEntry> {
    PROVIDER_CATALOG.iter().find(|entry| entry.name == name)
}

/// provider 名 → 环境变量名词根（大写、`-` 换 `_`）。
#[must_use]
pub fn env_name_root(provider: &str) -> String {
    provider.to_ascii_uppercase().replace(['-', '.'], "_")
}

/// 声明式模型基线（`in_default_catalog` 条目的 `models` 并集，保序去重）。
#[must_use]
pub fn declared_models() -> Vec<String> {
    let mut models: Vec<String> = Vec::new();
    for entry in PROVIDER_CATALOG.iter().filter(|e| e.in_default_catalog) {
        for model in entry.models {
            let model = (*model).to_owned();
            if !models.contains(&model) {
                models.push(model);
            }
        }
    }
    models
}

/// 是否存在任一 `LLM_PROVIDER_*_API_KEY`（决定走多 provider 装配还是
/// Phase 1 单 provider 回退）。
#[must_use]
pub fn has_provider_env() -> bool {
    PROVIDER_CATALOG
        .iter()
        .any(|entry| read_env(&api_key_env(entry.name)).is_some())
}

/// 扫描环境变量装配 provider 配置（顺序 = [`PROVIDER_CATALOG`] 顺序）。
///
/// 仅注册 `LLM_PROVIDER_<NAME>_API_KEY` 存在且非空的条目——未配密钥的
/// provider 既不实例化也不出现在模型清单里。
#[must_use]
pub fn provider_configs_from_env() -> Vec<ProviderConfig> {
    PROVIDER_CATALOG
        .iter()
        .filter_map(|entry| config_from_env_with(entry, read_env))
        .collect()
}

/// 单条目的环境装配（`lookup` 注入以便单测不污染进程环境）。
///
/// 返回 `None` 表示未配密钥（或密钥全为空白）→ 不注册。
#[must_use]
pub fn config_from_env_with(
    entry: &CatalogEntry,
    lookup: impl Fn(&str) -> Option<String>,
) -> Option<ProviderConfig> {
    let raw_keys = lookup(&api_key_env(entry.name))?;
    let root = env_name_root(entry.name);
    let strategy = lookup(&format!(
        "{PROVIDER_ENV_PREFIX}{root}_KEY_SELECTION_STRATEGY"
    ))
    .unwrap_or_else(|| {
        if entry.name == "zenmux" {
            "PRIORITY_FAILOVER"
        } else {
            "ROUND_ROBIN"
        }
        .to_owned()
    });
    let strategy = if strategy.eq_ignore_ascii_case("PRIORITY_FAILOVER") {
        KeySelectionStrategy::PriorityFailover
    } else {
        KeySelectionStrategy::RoundRobin
    };
    let allow_paid = lookup(&format!("{PROVIDER_ENV_PREFIX}{root}_ALLOW_PAID_FAILOVER"))
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    let subscription_present = raw_keys
        .split(',')
        .any(|key| key.trim().starts_with("sk-ss-v1-"));
    // A paid-only configuration is an explicit choice. A subscription configuration
    // must separately opt in before a quota failure can incur pay-as-you-go charges.
    let api_keys = ApiKeyRing::with_strategy(
        raw_keys
            .split(',')
            .map(str::trim)
            .filter(|key| {
                entry.name != "zenmux"
                    || allow_paid
                    || !subscription_present
                    || !key.starts_with("sk-ai-v1-")
            })
            .map(ApiKey::new)
            .collect(),
        strategy,
    );
    if api_keys.is_empty() {
        return None;
    }
    let base_url = lookup(&format!("{PROVIDER_ENV_PREFIX}{root}_BASE_URL"))
        .unwrap_or_else(|| entry.base_url.to_owned());
    let models = lookup(&format!("{PROVIDER_ENV_PREFIX}{root}_MODELS"))
        .map(|raw| split_csv(&raw))
        .filter(|models: &Vec<String>| !models.is_empty())
        .unwrap_or_else(|| entry.models.iter().map(|m| (*m).to_owned()).collect());
    let mut seen_models = std::collections::HashSet::new();
    let models: Vec<String> = models
        .into_iter()
        .filter(|model| !retired_model(model))
        .map(|model| local_model(entry.name, model))
        .filter(|model| seen_models.insert(model.clone()))
        .collect();
    let first = models.first()?;
    let default_model = lookup(&format!("{PROVIDER_ENV_PREFIX}{root}_DEFAULT_MODEL"))
        .map(|model| local_model(entry.name, model.trim().to_owned()))
        .filter(|model| models.contains(model))
        .unwrap_or_else(|| first.clone());
    Some(
        ProviderConfig::with_keys(entry.name, base_url, api_keys, default_model, models)
            .with_protocol(entry.protocol),
    )
}

/// 模型降级链（`ZK_MODEL_FALLBACK_CHAIN`，冒号分隔；未配置为空）。
#[must_use]
pub fn fallback_chain_from_env() -> Vec<String> {
    read_env(FALLBACK_CHAIN_ENV).map_or_else(Vec::new, |raw| {
        raw.split(':')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .map(str::to_owned)
            .collect()
    })
}

/// 某 provider 的密钥环境变量名。
#[must_use]
pub fn api_key_env(provider: &str) -> String {
    format!("{PROVIDER_ENV_PREFIX}{}_API_KEY", env_name_root(provider))
}

/// 读环境变量，空白视为未配置。
fn read_env(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

/// 逗号分隔切分（去空白项）。
fn split_csv(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::to_owned)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kimi_catalog_exposes_current_ids_and_keeps_subscription_route_distinct() {
        let models = declared_models();
        assert!(
            models
                .iter()
                .any(|model| model == "kimi-k3.1-pro-highspeed")
        );
        assert!(models.iter().any(|model| model == "k3.1-pro-highspeed"));
        for legacy in ["kimi-k3", "k3", "kimi-k3.1-pro", "k3.1-pro"] {
            assert!(!models.iter().any(|model| model == legacy));
        }
    }

    #[test]
    fn explicit_kimi_model_lists_preserve_pro_ids_without_aliasing() {
        for (provider, model) in [("moonshot", "kimi-k3.1-pro"), ("kimi-code", "k3.1-pro")] {
            let config = config_from_env_with(catalog_entry(provider).unwrap(), |key| {
                if key == api_key_env(provider) {
                    Some("synthetic-key".into())
                } else if key == format!("LLM_PROVIDER_{}_MODELS", env_name_root(provider)) {
                    Some(model.into())
                } else {
                    None
                }
            })
            .unwrap();
            assert_eq!(config.default_model, model);
            assert_eq!(config.models, [model]);
        }
    }

    #[test]
    fn subscription_does_not_silently_fail_over_to_paid_key() {
        let entry = catalog_entry("zenmux").unwrap();
        let configured = |allow: bool| {
            config_from_env_with(entry, |key| match key {
                "LLM_PROVIDER_ZENMUX_API_KEY" => Some("sk-ss-v1-sub,sk-ai-v1-paid".into()),
                "LLM_PROVIDER_ZENMUX_ALLOW_PAID_FAILOVER" if allow => Some("true".into()),
                _ => None,
            })
            .unwrap()
        };
        assert_eq!(configured(false).api_keys.len(), 1);
        let config = configured(true);
        assert_eq!(config.api_keys.len(), 2);
        let subscription = config.api_keys.next_key_at(1).unwrap();
        assert_eq!(subscription.expose(), "sk-ss-v1-sub");
        assert_eq!(config.api_keys.next_key_at(2).unwrap(), subscription);
        config.api_keys.mark_rate_limited_at(&subscription, 2, 100);
        assert_eq!(
            config.api_keys.next_key_at(3).unwrap().expose(),
            "sk-ai-v1-paid"
        );
        assert_eq!(config.api_keys.next_key_at(103).unwrap(), subscription);
    }

    #[test]
    fn qualified_models_normalize_once_in_both_directions() {
        for &(provider, local, wire) in QUALIFIED_MODELS {
            let root = env_name_root(provider);
            let config = config_from_env_with(catalog_entry(provider).unwrap(), |key| {
                if key == api_key_env(provider) {
                    Some("fixture".into())
                } else if key == format!("LLM_PROVIDER_{root}_MODELS") {
                    Some(format!("custom,{wire},{local},custom"))
                } else if key == format!("LLM_PROVIDER_{root}_DEFAULT_MODEL") {
                    Some(wire.into())
                } else {
                    None
                }
            })
            .unwrap();
            assert_eq!(config.models, ["custom", local]);
            assert_eq!(config.default_model, local);
            assert_eq!(upstream_model(provider, local), wire);
            assert_eq!(upstream_model("another", local), local);
        }
    }

    #[test]
    fn retired_models_do_not_reappear_from_environment_lists_or_defaults() {
        let configure = |raw: &str| {
            config_from_env_with(catalog_entry("dashscope").unwrap(), |key| match key {
                "LLM_PROVIDER_DASHSCOPE_API_KEY" => Some("fixture".into()),
                "LLM_PROVIDER_DASHSCOPE_MODELS" => Some(raw.into()),
                "LLM_PROVIDER_DASHSCOPE_DEFAULT_MODEL" => Some("qwen3.8-max-0902".into()),
                _ => None,
            })
        };
        assert!(configure("qwen3.8-max-0902,qwen4-max-preview").is_none());
        let cfg = configure("qwen3.8-max-0902,qwen4-max,custom").unwrap();
        assert_eq!(cfg.models, ["dashscope/qwen4-max", "custom"]);
        assert_eq!(cfg.default_model, "dashscope/qwen4-max");
    }

    #[test]
    fn dashscope_preset_matches_application_yml() {
        let cfg = ProviderConfig::dashscope(ApiKey::new("sk-x"));
        assert_eq!(cfg.name, "dashscope");
        assert_eq!(cfg.base_url, DASHSCOPE_BASE_URL);
        assert_eq!(cfg.default_model, "dashscope/qwen4-max");
        assert_eq!(cfg.models, vec!["dashscope/qwen4-max"]);
        assert_eq!(cfg.protocol, ProviderProtocol::OpenAiCompat);
        assert_eq!(cfg.api_keys.len(), 1);
    }

    #[test]
    fn config_debug_never_leaks_api_key() {
        let cfg = ProviderConfig::dashscope(ApiKey::new("sk-plaintext"));
        assert!(!format!("{cfg:?}").contains("sk-plaintext"));
        let multi = ProviderConfig::with_keys(
            "x",
            "https://e",
            ApiKeyRing::from_csv("sk-one,sk-two"),
            "m",
            vec![],
        );
        let rendered = format!("{multi:?}");
        assert!(!rendered.contains("sk-one") && !rendered.contains("sk-two"));
    }

    /// 目录逐条对照方案 §13-3 / 旧 application.yml（base-url + default-model）。
    #[test]
    fn catalog_matches_plan_matrix() {
        let expected = [
            (
                "dashscope-token-plan",
                DASHSCOPE_TOKEN_PLAN_BASE_URL,
                "deepseek-v4.1-flash",
                3,
            ),
            ("dashscope", DASHSCOPE_BASE_URL, "dashscope/qwen4-max", 1),
            ("deepseek", DEEPSEEK_BASE_URL, "deepseek-flash", 1),
            ("moonshot", MOONSHOT_BASE_URL, "kimi-k3.1-pro-highspeed", 1),
            ("kimi-code", KIMI_CODE_BASE_URL, "k3.1-pro-highspeed", 1),
            ("zhipu", ZHIPU_BASE_URL, "glm-5.4", 1),
            ("minimax", MINIMAX_BASE_URL, "MiniMax-M4", 1),
            (
                "minimax-token-plan",
                MINIMAX_TOKEN_PLAN_BASE_URL,
                "minimax-plan/MiniMax-M4",
                1,
            ),
            ("openai", OPENAI_BASE_URL, "gpt-6.3-astra", 1),
            (
                "openrouter",
                OPENROUTER_BASE_URL,
                "openrouter/anthropic/claude-fable-5.2",
                1,
            ),
            ("zenmux", ZENMUX_BASE_URL, "anthropic/claude-fable-5.2", 8),
            ("anthropic", ANTHROPIC_BASE_URL, "claude-sonnet-4-6", 3),
        ];
        assert_eq!(PROVIDER_CATALOG.len(), expected.len());
        for (entry, (name, base_url, default_model, model_count)) in
            PROVIDER_CATALOG.iter().zip(expected)
        {
            assert_eq!(entry.name, name);
            assert_eq!(entry.base_url, base_url, "{name} base_url");
            assert_eq!(entry.default_model, default_model, "{name} default_model");
            assert_eq!(entry.models.len(), model_count, "{name} models");
        }
        // 协议归属：仅 anthropic 走原生协议。
        for entry in PROVIDER_CATALOG {
            let expected = if entry.name == "anthropic" {
                ProviderProtocol::AnthropicNative
            } else {
                ProviderProtocol::OpenAiCompat
            };
            assert_eq!(entry.protocol, expected, "{} protocol", entry.name);
        }
    }

    /// 声明式基线与未配置密钥时的 `GET /api/models` 目录顺序一致。
    #[test]
    fn declared_models_match_current_catalog() {
        assert_eq!(
            declared_models(),
            vec![
                "deepseek-v4.1-flash",
                "bailian/glm-5.4",
                "qwen4-max",
                "dashscope/qwen4-max",
                "deepseek-flash",
                "kimi-k3.1-pro-highspeed",
                "k3.1-pro-highspeed",
                "glm-5.4",
                "MiniMax-M4",
                "minimax-plan/MiniMax-M4",
                "gpt-6.3-astra",
                "openrouter/anthropic/claude-fable-5.2",
                "anthropic/claude-fable-5.2",
                "anthropic/claude-opus-5.5",
                "anthropic/claude-sonnet-5.5",
                "anthropic/claude-haiku-5.5",
                "openai/gpt-6.3-astra",
                "google/gemini-4-neon",
                "x-ai/grok-4.7",
                "meta/muse-wonder-1.0",
            ]
        );
        for model in declared_models() {
            assert!(crate::is_known_model(&model), "{model}");
            assert!(!retired_model(&model), "{model}");
        }
    }

    /// 环境变量名词根对齐旧 `.env`（`dashscope-token-plan` → `DASHSCOPE_TOKEN_PLAN`）。
    #[test]
    fn env_names_match_legacy_dotenv() {
        assert_eq!(
            env_name_root("dashscope-token-plan"),
            "DASHSCOPE_TOKEN_PLAN"
        );
        assert_eq!(
            api_key_env("dashscope-token-plan"),
            "LLM_PROVIDER_DASHSCOPE_TOKEN_PLAN_API_KEY"
        );
        assert_eq!(api_key_env("moonshot"), "LLM_PROVIDER_MOONSHOT_API_KEY");
    }

    #[test]
    fn env_scan_registers_only_keyed_providers() {
        let env = |key: &str| match key {
            "LLM_PROVIDER_MOONSHOT_API_KEY" => Some("sk-a,sk-b".to_owned()),
            "LLM_PROVIDER_ZHIPU_API_KEY" => Some("   ".to_owned()),
            _ => None,
        };
        let moonshot = config_from_env_with(catalog_entry("moonshot").unwrap(), env)
            .expect("keyed provider registers");
        assert_eq!(moonshot.name, "moonshot");
        assert_eq!(moonshot.base_url, MOONSHOT_BASE_URL);
        assert_eq!(moonshot.api_keys.len(), 2, "csv keys build a rotation ring");
        assert_eq!(moonshot.models.len(), 1);
        assert_eq!(moonshot.default_model, "kimi-k3.1-pro-highspeed");
        // 空白密钥 = 未配置；无密钥变量 = 未配置。
        assert!(config_from_env_with(catalog_entry("zhipu").unwrap(), env).is_none());
        assert!(config_from_env_with(catalog_entry("deepseek").unwrap(), env).is_none());
    }

    #[test]
    fn env_overrides_base_url_models_and_default_model() {
        let env = |key: &str| match key {
            "LLM_PROVIDER_DEEPSEEK_API_KEY" => Some("sk-x".to_owned()),
            "LLM_PROVIDER_DEEPSEEK_BASE_URL" => Some("https://gw.internal/v1".to_owned()),
            "LLM_PROVIDER_DEEPSEEK_MODELS" => Some("deepseek-chat, deepseek-r2 ,".to_owned()),
            _ => None,
        };
        let cfg = config_from_env_with(catalog_entry("deepseek").unwrap(), env).expect("registers");
        assert_eq!(cfg.base_url, "https://gw.internal/v1");
        assert_eq!(cfg.models, vec!["deepseek-chat", "deepseek-r2"]);
        // 未显式给默认模型 → 取清单首项（对齐旧 provider 首模型语义）。
        assert_eq!(cfg.default_model, "deepseek-chat");
    }
}
