//! Translate provider usage snapshots into one inclusive input-token count.
use serde_json::Value;
use zk_protocol::Usage;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Wire {
    Chat,
    ZenMuxClaude,
    Responses,
}

pub(crate) fn count(value: &Value) -> Option<i64> {
    value.as_i64().filter(|n| *n >= 0)
}

// The first present alias is authoritative, even if it reports zero.
// A malformed count cannot be treated as a verified zero for pricing.
fn writes<'a>(aliases: impl IntoIterator<Item = &'a Value>) -> Option<i64> {
    aliases
        .into_iter()
        .find(|v| !v.is_null())
        .map_or(Some(0), count)
}

pub(crate) fn parse(usage: &Value, wire: Wire) -> Option<Usage> {
    let (input, output, details) = match wire {
        Wire::Chat | Wire::ZenMuxClaude => (
            "prompt_tokens",
            "completion_tokens",
            &usage["prompt_tokens_details"],
        ),
        Wire::Responses => (
            "input_tokens",
            "output_tokens",
            &usage["input_tokens_details"],
        ),
    };
    let input = count(&usage[input])?;
    let output_tokens = count(&usage[output])?;
    let read =
        count(&details["cached_tokens"]).or_else(|| count(&usage["prompt_cache_hit_tokens"]));
    let created = if wire == Wire::ZenMuxClaude {
        writes([
            &details["cacheCreationInputTokens"],
            &details["cache_creation_input_tokens"],
            &details["cache_write_tokens"],
            &usage["cache_creation_input_tokens"],
        ])
    } else {
        writes([
            &details["cache_write_tokens"],
            &details["cacheCreationInputTokens"],
            &details["cache_creation_input_tokens"],
            &usage["cache_creation_input_tokens"],
        ])
    };
    let ttl = &details["cache_write_tokens_details"];
    let long = writes([
        &ttl["ttl_12h_tokens"],
        &ttl["ttl_1h_tokens"],
        &details["ephemeral_1h_input_tokens"],
        &details["cache_creation"]["ephemeral_1h_input_tokens"],
    ]);
    let cached = read.unwrap_or(0);
    let written = created.unwrap_or(0);
    let cache = cached.checked_add(written)?;
    let input_tokens = if wire == Wire::ZenMuxClaude {
        input.checked_add(cache)?
    } else {
        input
    };
    input_tokens.checked_add(output_tokens)?;
    // Keep trustworthy input/output even when cache metadata is malformed.
    let valid = cache <= input_tokens && long.is_some_and(|v| v <= written) && created.is_some();
    Some(Usage {
        input_tokens,
        output_tokens,
        cache_read_input_tokens: if cache <= input_tokens { cached } else { 0 },
        cache_creation_input_tokens: if valid { written } else { 0 },
        cache_long_write_tokens: if valid { long.unwrap_or(0) } else { 0 },
        cache_read_reported: valid && read.is_some(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn normalizes_cache_once_and_preserves_long_writes_and_explicit_zero() {
        let usage = json!({"prompt_tokens":100,"completion_tokens":5,"prompt_tokens_details":{
            "cached_tokens":20,"cache_write_tokens":0,"cacheCreationInputTokens":10,
            "cache_creation":{"ephemeral_1h_input_tokens":4}}});
        let claude = parse(&usage, Wire::ZenMuxClaude).unwrap();
        assert_eq!(claude.input_tokens, 130);
        assert_eq!(claude.cache_creation_input_tokens, 10);
        assert_eq!(claude.cache_long_write_tokens, 4);
        assert!(claude.cache_read_reported);
        let chat = parse(
            &json!({"prompt_tokens":100,"completion_tokens":5,"prompt_cache_hit_tokens":20}),
            Wire::Chat,
        )
        .unwrap();
        assert_eq!(chat.input_tokens, 100);
        assert_eq!(chat.cache_read_input_tokens, 20);
        let mut raw = json!({"input_tokens":100,"output_tokens":3});
        assert!(!parse(&raw, Wire::Responses).unwrap().cache_read_reported);
        raw["input_tokens_details"] = json!({"cached_tokens":0,"cache_write_tokens":9,
            "cache_write_tokens_details":{"ttl_12h_tokens":7}});
        let direct = parse(&raw, Wire::Responses).unwrap();
        assert!(direct.cache_read_reported);
        assert_eq!(direct.cache_long_write_tokens, 7);
        raw["input_tokens_details"]["cache_write_tokens"] = json!("invalid");
        assert!(!parse(&raw, Wire::Responses).unwrap().cache_read_reported);
        raw["output_tokens"] = Value::Null;
        assert!(parse(&raw, Wire::Responses).is_none());
    }
}
