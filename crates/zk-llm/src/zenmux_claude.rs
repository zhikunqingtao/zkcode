//! `ZenMux` Claude uses Chat Completions with signed reasoning blocks. Never
//! reconstruct those blocks from display text. Reuse only a complete chain
//! bound to this endpoint, credential, tool definitions and conversation.
use super::{ToolCallAccumulator, accumulate_tool_call, stream_error_status};
use crate::{
    ApiKey, ApiKeyRing, ChatRequest, FinishReason, ProviderError, ProviderEvent,
    ProviderResponseState, Role, ToolCallRequest, usage,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, OnceLock};
use zk_protocol::Usage;

const STATE: &str = "zenmux_claude_reasoning";

pub(super) fn applies(provider: &str, model: &str) -> bool {
    provider == "zenmux"
        && matches!(
            model,
            "anthropic/claude-fable-5.2"
                | "anthropic/claude-opus-5.5"
                | "anthropic/claude-sonnet-5.5"
                | "anthropic/claude-haiku-5.5"
        )
}

fn invalid(reason: &str) -> ProviderError {
    ProviderError::Parse {
        message: format!("INVALID_CLAUDE_STREAM: {reason}"),
    }
}

// A fingerprint contains only canonicalized data and never enters logs. Length
// framing prevents ambiguity between adjacent variable-length inputs.
#[derive(Clone)]
struct Prefix(Sha256);
impl Prefix {
    fn add(&mut self, bytes: &[u8]) {
        self.0.update((bytes.len() as u64).to_be_bytes());
        self.0.update(bytes);
    }

    fn json(&mut self, mut value: Value) {
        value.sort_all_objects();
        self.add(value.to_string().as_bytes());
    }

    fn tag(&self, visible: Value, details: &Value, root: bool) -> String {
        let mut bound = self.clone();
        bound.add(&[u8::from(root)]);
        bound.json(visible);
        bound.json(details.clone());
        format!("{:x}", bound.0.finalize())
    }
}

fn visible(content: &str, calls: &[ToolCallRequest]) -> Result<Value, ProviderError> {
    let mut tools = Vec::with_capacity(calls.len());
    for call in calls {
        let raw = if call.arguments.trim().is_empty() {
            "{}"
        } else {
            &call.arguments
        };
        let args = serde_json::from_str::<Value>(raw)
            .ok()
            .filter(Value::is_object)
            .ok_or_else(|| ProviderError::Parse {
                message: "INVALID_TOOL_INPUT_JSON".into(),
            })?;
        tools.push(json!({"id":call.id,"name":call.name,"input":args}));
    }
    Ok(json!({"content":content,"tools":tools}))
}

pub(super) struct Binding {
    prefix: Prefix,
    root: bool,
    history: bool,
    model: String,
    key: ApiKey,
    keys: ApiKeyRing,
}

// Only the newest intact chain can be replayed. A new root after a reset is
// a barrier: later calls must never bring an older signature back to life.
fn bind(
    request: &ChatRequest,
    body: &mut Value,
    mut prefix: Prefix,
    reset: bool,
) -> Option<Prefix> {
    let offset = usize::from(request.system_text().is_some());
    let start = if reset {
        None
    } else {
        request.messages.iter().rposition(|message| {
            message.role == Role::Assistant
                && message.provider_state.as_ref().is_some_and(|state| {
                    state
                        .output
                        .iter()
                        .any(|item| item["type"] == STATE && item["root"] == true)
                })
        })
    };
    if !reset && start.is_none() {
        return None;
    }
    let messages = body["messages"].as_array_mut()?;
    for (index, wire) in messages.iter_mut().enumerate() {
        if wire["role"] != "assistant" {
            prefix.json(wire.clone());
            continue;
        }
        let i = index.checked_sub(offset)?;
        let message = request.messages.get(i)?;
        wire.as_object_mut()?.remove("reasoning_details");
        wire.as_object_mut()?.remove("reasoning_content");
        let visible = visible(&message.content, &message.tool_calls).ok()?;
        if start.is_some_and(|first| i >= first) {
            let state = message.provider_state.as_ref()?;
            let [item] = state.output.as_slice() else {
                return None;
            };
            let details = &item["reasoning_details"];
            let root = start == Some(i);
            if state.provider != "zenmux"
                || state.model != request.model
                || item["type"] != STATE
                || item["root"] != root
                || !details.is_array()
                || item["tag"] != prefix.tag(visible.clone(), details, root)
            {
                return None;
            }
            if !details.as_array()?.is_empty() {
                wire["reasoning_details"] = details.clone();
            }
        }
        prefix.json(json!({"assistant":visible,"reasoning_details":wire["reasoning_details"]}));
    }
    Some(prefix)
}

/// Cache markers move as the conversation grows. Apply only after fingerprinting
/// so an unchanged history remains reusable across those moves.
fn mark_cache(body: &mut Value) {
    if let Some(last) = body
        .get_mut("tools")
        .and_then(Value::as_array_mut)
        .and_then(|tools| tools.last_mut())
    {
        last["cache_control"] = json!({"type":"ephemeral"});
    }
    let mut users = 0;
    let mut system = false;
    let Some(messages) = body["messages"].as_array_mut() else {
        return;
    };
    for wire in messages.iter_mut().rev() {
        if let Some(text) = wire["content"]
            .as_str()
            .filter(|text| !text.trim().is_empty())
        {
            wire["content"] = json!([{"type":"text","text":text}]);
        }
        let marker = match wire["role"].as_str() {
            Some("user") if users < 2 => false,
            Some("system") if !system => true,
            _ => continue,
        };
        if let Some(part) = wire["content"].as_array_mut().and_then(|parts| {
            parts.iter_mut().rev().find(|part| {
                part["type"] == "text"
                    && part["text"].as_str().is_some_and(|s| !s.trim().is_empty())
            })
        }) {
            part["cache_control"] = json!({"type":"ephemeral"});
            if marker {
                system = true;
            } else {
                users += 1;
            }
        }
    }
}

pub(super) fn prepare(
    request: &ChatRequest,
    body: &mut Value,
    endpoint: &str,
    key: &ApiKey,
    keys: &ApiKeyRing,
) -> Result<Binding, ProviderError> {
    let mut base = Prefix(Sha256::new());
    for value in ["zenmux-claude-v1", &request.model, endpoint, key.expose()] {
        base.add(value.as_bytes());
    }
    base.json(body["tools"].clone());
    let history = request.messages.iter().any(|message| {
        message
            .provider_state
            .as_ref()
            .is_some_and(|state| state.output.iter().any(|item| item["type"] == STATE))
    });
    let mut root = !history;
    let mut bound = bind(request, body, base.clone(), root);
    mark_cache(body);
    // Re-validate a reset request before allowing it on the wire. Drop only
    // optional signed state; public tool calls, results and images must survive.
    if bound.is_none()
        || history
            && crate::payload_guard::validate(body, &request.model, request.max_tokens).is_err()
    {
        root = true;
        *body = super::build_provider_request(request, "zenmux");
        bound = bind(request, body, base, true);
        mark_cache(body);
    }
    let prefix = bound.ok_or_else(|| invalid("invalid assistant history"))?;
    Ok(Binding {
        prefix,
        root,
        history,
        model: request.model.clone(),
        key: key.clone(),
        keys: keys.clone(),
    })
}

#[derive(Default)]
pub(super) struct Collector {
    pub binding: Arc<OnceLock<Binding>>,
    frame: String,
    details: BTreeMap<u32, Value>,
    text: String,
    tools: Vec<ToolCallRequest>,
    identities: BTreeMap<u64, ToolCallAccumulator>,
    finish: Option<FinishReason>,
    usage: Option<Usage>,
    collected: usize,
}

impl Collector {
    fn capture_usage(
        &mut self,
        chunk: &Value,
        choice: &Value,
        events: &mut VecDeque<ProviderEvent>,
    ) {
        if let Some(usage) = usage::parse(&chunk["usage"], usage::Wire::ZenMuxClaude) {
            if choice.is_null()
                || !chunk["error"].is_null()
                || !choice["error"].is_null()
                || choice["finish_reason"]
                    .as_str()
                    .is_some_and(|s| !s.trim().is_empty())
            {
                self.usage = Some(usage);
                events.push_back(ProviderEvent::UsageUpdate { usage });
            } else {
                events.push_back(ProviderEvent::PartialUsage { usage });
            }
        }
    }

    pub(super) fn feed(
        &mut self,
        line: &str,
        events: &mut VecDeque<ProviderEvent>,
    ) -> Result<bool, ProviderError> {
        if let Some(raw) = line.strip_prefix("data:") {
            self.frame.push_str(raw.strip_prefix(' ').unwrap_or(raw));
            self.frame.push('\n');
        }
        if !line.is_empty() || self.frame.is_empty() {
            return Ok(false);
        }
        let data = std::mem::take(&mut self.frame);
        if data.trim() == "[DONE]" {
            self.complete(events)?;
            return Ok(true);
        }
        if data.trim().is_empty() {
            return Ok(false);
        }
        let chunk = serde_json::from_str::<Value>(&data)
            .ok()
            .filter(Value::is_object)
            .ok_or_else(|| invalid("invalid event JSON"))?;
        let choice = &chunk["choices"][0];
        self.capture_usage(&chunk, choice, events);
        if let Some(error) = [&chunk["error"], &choice["error"]]
            .into_iter()
            .find(|e| !e.is_null())
        {
            let status = stream_error_status(error);
            if let (Some(status), Some(binding)) = (status, self.binding.get()) {
                if status == 429 {
                    binding.keys.mark_rate_limited(&binding.key);
                }
                let mut failure = super::response_error(
                    "zenmux",
                    status,
                    &json!({"error": error}).to_string(),
                    None,
                    false,
                    &binding.keys,
                    &binding.key,
                );
                if (!self.details.is_empty()
                    || !self.identities.is_empty()
                    || self.finish.is_some())
                    && let ProviderError::Http { retryable, .. } = &mut failure
                {
                    *retryable = false;
                }
                return Err(failure);
            }
            return Err(ProviderError::Stream {
                code: "ZENMUX_CLAUDE_ERROR".into(),
                message: error["message"]
                    .as_str()
                    .unwrap_or("Claude stream failed")
                    .chars()
                    .take(512)
                    .collect(),
            });
        }
        if choice.is_null() {
            return Ok(false);
        }
        if choice["finish_reason"] == "error" {
            return Err(invalid("upstream generation failed"));
        }
        if self.finish.is_some() {
            return Err(invalid("choice after finish"));
        }
        let delta = &choice["delta"];
        let visible = self.merge_details(&delta["reasoning_details"])?;
        let thinking = delta["reasoning"]
            .as_str()
            .or_else(|| delta["reasoning_content"].as_str())
            .unwrap_or(&visible);
        if !thinking.is_empty() {
            events.push_back(ProviderEvent::ThinkingDelta {
                thinking: thinking.into(),
            });
        }
        if let Some(text) = delta["content"].as_str().filter(|v| !v.is_empty()) {
            self.text.push_str(text);
            events.push_back(ProviderEvent::TextDelta { text: text.into() });
        }
        self.accept_tools(&delta["tool_calls"])?;
        if let Some(stop) = choice["finish_reason"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
        {
            self.finish = Some(FinishReason::from_openai(stop));
        }
        Ok(false)
    }

    fn merge_details(&mut self, fragments: &Value) -> Result<String, ProviderError> {
        if fragments.is_null() {
            return Ok(String::new());
        }
        let mut visible = String::new();
        for fragment in fragments
            .as_array()
            .ok_or_else(|| invalid("reasoning_details must be an array"))?
        {
            let index = match &fragment["index"] {
                Value::Null => 0,
                Value::String(s) => s.parse().map_err(|_| invalid("invalid index"))?,
                value => value
                    .as_u64()
                    .and_then(|n| u32::try_from(n).ok())
                    .ok_or_else(|| invalid("invalid index"))?,
            };
            self.collected = self.collected.saturating_add(fragment.to_string().len());
            if self.collected > super::MAX_SSE_EVENT_BYTES {
                return Err(invalid("reasoning payload too large"));
            }
            let target = self.details.entry(index).or_insert_with(|| json!({}));
            for (name, value) in fragment
                .as_object()
                .ok_or_else(|| invalid("invalid detail"))?
            {
                if matches!(name.as_str(), "text" | "signature" | "summary" | "data") {
                    let text = value
                        .as_str()
                        .ok_or_else(|| invalid("non-text reasoning fragment"))?;
                    if let Value::String(previous) = &mut target[name] {
                        previous.push_str(text);
                    } else {
                        target[name] = value.clone();
                    }
                } else if target.get(name).is_none() {
                    target[name] = value.clone();
                } else if target[name] != *value {
                    return Err(invalid("conflicting reasoning metadata"));
                }
            }
            match target["type"].as_str() {
                Some("reasoning.text") => {
                    visible.push_str(fragment["text"].as_str().unwrap_or_default());
                }
                Some("reasoning.summary") => {
                    visible.push_str(fragment["summary"].as_str().unwrap_or_default());
                }
                _ => {}
            }
        }
        Ok(visible)
    }

    fn accept_tools(&mut self, fragments: &Value) -> Result<(), ProviderError> {
        if fragments.is_null() {
            return Ok(());
        }
        for call in fragments
            .as_array()
            .ok_or_else(|| invalid("invalid tool calls"))?
        {
            if call["index"].as_u64().is_none() {
                return Err(invalid("missing tool index"));
            }
            let mut events = Vec::new();
            if let Some(failure) = accumulate_tool_call(call, &mut self.identities, &mut events) {
                return Err(failure);
            }
            for event in events {
                match event {
                    ProviderEvent::ToolUseStart { id, name } => {
                        if self.tools.iter().any(|call| call.id == id) {
                            return Err(invalid("duplicate tool id"));
                        }
                        self.tools.push(ToolCallRequest {
                            id,
                            name,
                            arguments: String::new(),
                        });
                    }
                    ProviderEvent::ToolInputDelta { id, delta } => {
                        let tool = self
                            .tools
                            .iter_mut()
                            .find(|tool| tool.id == id)
                            .ok_or_else(|| invalid("unknown tool id"))?;
                        tool.arguments.push_str(&delta);
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    pub(super) fn complete(
        &mut self,
        events: &mut VecDeque<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        if !self.frame.is_empty() {
            return Err(invalid("incomplete SSE event"));
        }
        let finish_reason = self
            .finish
            .take()
            .ok_or_else(|| invalid("missing finish_reason"))?;
        finish_reason.validate_batch(!self.tools.is_empty())?;
        if self.tools.len() != self.identities.len() {
            return Err(invalid("inconsistent tool batch"));
        }
        let public = visible(&self.text, &self.tools)?;
        let binding = self
            .binding
            .get()
            .ok_or_else(|| invalid("missing request binding"))?;
        if !self.details.is_empty() || binding.history {
            for detail in self.details.values() {
                if detail["type"].as_str().is_none_or(|s| s.trim().is_empty())
                    || detail["type"] == "reasoning.text"
                        && detail["signature"]
                            .as_str()
                            .is_none_or(|s| s.trim().is_empty())
                {
                    return Err(invalid("unsigned or incomplete reasoning"));
                }
            }
            let details = Value::Array(std::mem::take(&mut self.details).into_values().collect());
            let tag = binding.prefix.tag(public, &details, binding.root);
            events.push_back(ProviderEvent::ResponseState {state:ProviderResponseState {
                provider:"zenmux".into(),model:binding.model.clone(),
                output:vec![json!({"type":STATE,"reasoning_details":details,"tag":tag,"root":binding.root})],
            }});
        }
        for tool in std::mem::take(&mut self.tools) {
            events.push_back(ProviderEvent::ToolUseStart {
                id: tool.id.clone(),
                name: tool.name,
            });
            events.push_back(ProviderEvent::ToolInputDelta {
                id: tool.id,
                delta: tool.arguments,
            });
        }
        events.push_back(ProviderEvent::Finish {
            finish_reason,
            usage: self.usage,
        });
        Ok(())
    }
}
