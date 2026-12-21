//! Explicit request options share one conservative capability policy. Defaults
//! stay in the adapters; an unsupported override is rejected before dispatch.

use crate::{ChatRequest, ProviderError};

/// Portable names for model reasoning effort (not a token budget).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ReasoningEffort {
    /// Low reasoning effort.
    Low,
    /// Medium reasoning effort.
    Medium,
    /// High reasoning effort.
    High,
    /// Extra-high reasoning effort.
    XHigh,
    /// Maximum reasoning effort.
    Max,
}

impl ReasoningEffort {
    /// Provider wire value, with no implicit conversion between max and xhigh.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::XHigh => "xhigh",
            Self::Max => "max",
        }
    }
}

/// Known explicit effort levels for the model's built-in transport. Do not infer
/// effort support merely from `supports_thinking`: budget-based models differ.
#[must_use]
pub fn supported_reasoning_efforts(model: &str) -> &'static [ReasoningEffort] {
    use ReasoningEffort::{High, Low, Max, XHigh};
    match model {
        "deepseek-v4-flash"
        | "deepseek-v4-pro"
        | "deepseek-flash"
        | "deepseek-v4.1-flash"
        | "deepseek-v4-pro-0813"
        | "deepseek-v4-flash-0731"
        | "kimi-k3.1-pro"
        | "k3.1-pro" => &[Low, High, Max],
        "openai/gpt-5.6-sol" | "openai/gpt-6-astra" | "openai/gpt-6.3-astra" => &[XHigh],
        "google/gemini-3.8-flash"
        | "x-ai/grok-4.6"
        | "google/gemini-4-neon"
        | "x-ai/grok-4.7"
        | "meta/muse-wonder-1.0" => &[High],
        // OpenRouter's namespaced routes are deliberately exact: custom routes
        // must not inherit a claim of support from an arbitrary string prefix.
        "gpt-5.6-sol"
        | "gpt-6-astra"
        | "gpt-6.3-astra"
        | "MiniMax-M4"
        | "minimax-plan/MiniMax-M4"
        | "glm-5.4"
        | "bailian/glm-5.4"
        | "openrouter/anthropic/claude-fable-5.2"
        | "kimi-k3.1-pro-highspeed"
        | "k3.1-pro-highspeed"
        | "kimi-k3"
        | "kimi-for-coding"
        | "k3"
        | "glm-5.3"
        | "glm-5.3-flash"
        | "bailian/glm-5.3"
        | "openrouter/anthropic/claude-fable-5.1"
        | "openrouter/openai/gpt-6-astra" => &[Max],
        _ => &[],
    }
}

/// The same model can have a different wire vocabulary on another transport.
#[must_use]
pub fn supported_reasoning_efforts_for_provider(
    provider: &str,
    model: &str,
) -> &'static [ReasoningEffort] {
    if provider == "anthropic" {
        return &[];
    }
    if model.starts_with("openai/") && !crate::responses::uses_responses(provider, model) {
        return match model {
            "openai/gpt-5.6-sol" | "openai/gpt-6-astra" => &[ReasoningEffort::Max],
            _ => &[],
        };
    }
    supported_reasoning_efforts(model)
}

/// Validate an explicit effort against the built-in model's default transport.
///
/// # Errors
/// Unsupported models or levels return an actionable configuration diagnostic.
pub fn validate_reasoning_effort(model: &str, effort: ReasoningEffort) -> Result<(), String> {
    validate_effort(model, effort, supported_reasoning_efforts(model))
}

fn validate_effort(
    model: &str,
    effort: ReasoningEffort,
    supported: &[ReasoningEffort],
) -> Result<(), String> {
    if supported.contains(&effort) {
        Ok(())
    } else {
        Err(format!(
            "UNSUPPORTED_REASONING_EFFORT: model '{model}' does not support '{}'",
            effort.as_str()
        ))
    }
}

/// Explicit, non-Highspeed Pro routes still support low/high/max overrides.
pub(crate) fn is_kimi_pro_with_effort_levels(model: &str) -> bool {
    matches!(model, "kimi-k3.1-pro" | "k3.1-pro")
}

/// The built-in subscription IDs use a fixed effort on Kimi Code.
pub(crate) fn is_kimi_code_max_model(model: &str) -> bool {
    matches!(model, "k3.1-pro-highspeed" | "kimi-for-coding")
}

/// Kimi routes whose wire protocol keeps thinking enabled even when disabled
/// in the caller's preferences. Query preflight and the adapter must agree.
#[must_use]
pub fn kimi_always_thinks(provider: &str, model: &str) -> bool {
    is_kimi_pro_with_effort_levels(model)
        || model == "kimi-k3.1-pro-highspeed"
        || (provider == "kimi-code" && is_kimi_code_max_model(model))
}

/// Routes that require reasoning even if a caller turns off the global switch.
#[must_use]
pub fn always_thinks(provider: &str, model: &str) -> bool {
    kimi_always_thinks(provider, model)
        || matches!(model, "MiniMax-M4" | "minimax-plan/MiniMax-M4" | "glm-5.4")
        || matches!(
            (provider, model),
            ("openai", "gpt-6.3-astra")
                | ("openrouter", "openrouter/anthropic/claude-fable-5.2")
                | ("dashscope-token-plan", "bailian/glm-5.4")
        )
}

/// Validate explicit options before reserving a physical call or opening HTTP.
///
/// # Errors
/// Rejects unsupported effort, contradictory thinking, malformed stops, and
/// Responses stop sequences (that protocol has no stop-sequence parameter).
pub fn validate_request_options(
    request: &ChatRequest,
    provider: &str,
) -> Result<(), ProviderError> {
    let reject = |message| ProviderError::Preflight { message };
    let thinking_disabled = match request.summary_thinking {
        Some(crate::SummaryThinkingMode::Off) => true,
        Some(crate::SummaryThinkingMode::Low | crate::SummaryThinkingMode::Max) => false,
        None => !request.thinking.requires_support(),
    };
    if thinking_disabled
        && (matches!(request.model.as_str(), "glm-5.3" | "glm-5.3-flash")
            || (provider == "dashscope-token-plan" && request.model == "bailian/glm-5.3"))
    {
        return Err(reject(
            "UNSUPPORTED_THINKING_DISABLED: this GLM model requires thinking mode".into(),
        ));
    }
    if thinking_disabled && provider == "openai" && request.model == "gpt-6-astra" {
        return Err(reject(
            "UNSUPPORTED_THINKING_DISABLED: direct GPT-6 Astra requires thinking mode".into(),
        ));
    }
    if let Some(effort) = request.reasoning_effort {
        if (!request.thinking.requires_support() && !always_thinks(provider, &request.model))
            || request.summary_thinking.is_some()
        {
            return Err(reject("REASONING_OPTIONS_CONFLICT: explicit effort requires enabled thinking and cannot override independent summary settings".into()));
        }
        validate_effort(
            &request.model,
            effort,
            supported_reasoning_efforts_for_provider(provider, &request.model),
        )
        .map_err(reject)?;
    }
    if request.stop_sequences.len() > 4
        || request
            .stop_sequences
            .iter()
            .any(|stop| stop.is_empty() || stop.len() > 1024)
    {
        return Err(reject("INVALID_STOP_SEQUENCES: use at most four nonempty sequences of at most 1024 UTF-8 bytes".into()));
    }
    if !request.stop_sequences.is_empty()
        && crate::responses::uses_responses(provider, &request.model)
    {
        return Err(reject(
            "UNSUPPORTED_STOP_SEQUENCES: Responses transport does not accept stop sequences".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ThinkingMode;

    #[test]
    fn explicit_options_fail_closed_without_changing_defaults() {
        let mut request = ChatRequest::new("custom-model");
        assert!(validate_request_options(&request, "custom").is_ok());
        request.thinking = ThinkingMode::Enabled;
        request.reasoning_effort = Some(ReasoningEffort::Max);
        assert!(validate_request_options(&request, "custom").is_err());
        request.model = "deepseek-flash".into();
        assert!(validate_request_options(&request, "deepseek").is_ok());
        request.reasoning_effort = Some(ReasoningEffort::Medium);
        assert!(validate_request_options(&request, "deepseek").is_err());
    }

    #[test]
    fn highspeed_routes_only_allow_max_and_do_not_match_custom_ids() {
        for (provider, model) in [
            ("moonshot", "kimi-k3.1-pro-highspeed"),
            ("kimi-code", "k3.1-pro-highspeed"),
            ("kimi-code", "kimi-for-coding"),
        ] {
            assert_eq!(supported_reasoning_efforts(model), &[ReasoningEffort::Max]);
            let mut request = ChatRequest::new(model).with_thinking(ThinkingMode::Disabled);
            request.reasoning_effort = Some(ReasoningEffort::Max);
            assert!(validate_request_options(&request, provider).is_ok());
            request.reasoning_effort = Some(ReasoningEffort::Low);
            assert!(matches!(
                validate_request_options(&request, provider),
                Err(ProviderError::Preflight { message })
                if message.starts_with("UNSUPPORTED_REASONING_EFFORT:")
            ));
        }
        assert!(!kimi_always_thinks("custom", "k3.1-pro-highspeed"));
        assert!(!kimi_always_thinks("custom", "kimi-for-coding"));
        assert!(supported_reasoning_efforts("custom-kimi-k3.1-pro-highspeed").is_empty());
    }

    #[test]
    fn kimi_pro_efforts_keep_thinking_enabled_but_reject_unsupported_levels() {
        for (provider, model) in [("moonshot", "kimi-k3.1-pro"), ("kimi-code", "k3.1-pro")] {
            let mut request = ChatRequest::new(model).with_thinking(ThinkingMode::Disabled);
            assert!(validate_request_options(&request, provider).is_ok());
            for effort in [
                ReasoningEffort::Low,
                ReasoningEffort::High,
                ReasoningEffort::Max,
            ] {
                request.reasoning_effort = Some(effort);
                assert!(validate_request_options(&request, provider).is_ok());
            }
            for effort in [ReasoningEffort::Medium, ReasoningEffort::XHigh] {
                request.reasoning_effort = Some(effort);
                assert!(matches!(
                    validate_request_options(&request, provider),
                    Err(ProviderError::Preflight { message })
                    if message.starts_with("UNSUPPORTED_REASONING_EFFORT:")
                ));
            }
            request.reasoning_effort = Some(ReasoningEffort::Low);
            request.summary_thinking = Some(crate::SummaryThinkingMode::Low);
            assert!(matches!(
                validate_request_options(&request, provider),
                Err(ProviderError::Preflight { message })
                if message.starts_with("REASONING_OPTIONS_CONFLICT:")
            ));
        }
        for model in ["kimi-k3", "k3", "kimi-for-coding"] {
            assert_eq!(supported_reasoning_efforts(model), &[ReasoningEffort::Max]);
        }
        assert!(supported_reasoning_efforts("custom-kimi-k3.1-pro").is_empty());
    }

    #[test]
    fn transport_effort_and_stop_contracts_are_not_silently_converted() {
        let mut request =
            ChatRequest::new("openai/gpt-6-astra").with_thinking(ThinkingMode::Enabled);
        request.reasoning_effort = Some(ReasoningEffort::XHigh);
        assert!(validate_request_options(&request, "zenmux").is_ok());
        assert!(validate_request_options(&request, "openai").is_err());
        request.stop_sequences = vec!["END".into()];
        assert!(validate_request_options(&request, "zenmux").is_err());
        request.model = "deepseek-flash".into();
        request.reasoning_effort = Some(ReasoningEffort::Low);
        assert!(validate_request_options(&request, "deepseek").is_ok());
        request.stop_sequences.push(String::new());
        assert!(validate_request_options(&request, "deepseek").is_err());
    }
}
