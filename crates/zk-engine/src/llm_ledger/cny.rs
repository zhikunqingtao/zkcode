//! Display-only catalog estimates. Never used for USD reservations or admission.

use std::sync::LazyLock;

use zk_protocol::Usage;

struct Rate {
    models: &'static str,
    minimum: i64,
    peak: bool,
    // Ordinary input, cached input, short write, long write, output.
    per_million: [f64; 5],
}

fn parse_catalog(markdown: &'static str) -> Option<Vec<Rate>> {
    let mut rates = Vec::new();
    for row in markdown
        .lines()
        .map(str::trim)
        .filter(|row| row.starts_with('|'))
    {
        let fields = row
            .trim_matches('|')
            .split('|')
            .map(str::trim)
            .collect::<Vec<_>>();
        let [models, tier, input, read, short, long, output] = fields.as_slice() else {
            return None;
        };
        if *models == "模型 ID" || models.starts_with("---") {
            continue;
        }
        let peak = *tier == "忙时";
        let minimum = if peak { 0 } else { tier.parse::<i64>().ok()? };
        if minimum < 0 || models.split(',').any(|id| id.trim().is_empty()) {
            return None;
        }
        let price = |value: &str| {
            value
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite() && *v >= 0.0)
        };
        let plain = price(input)?;
        let write = |value: &str| {
            if value == "-" {
                Some(plain)
            } else {
                price(value)
            }
        };
        rates.push(Rate {
            models,
            minimum,
            peak,
            per_million: [
                plain,
                price(read)?,
                write(short)?,
                write(long)?,
                price(output)?,
            ],
        });
    }
    Some(rates)
}

static CATALOG: LazyLock<Vec<Rate>> = LazyLock::new(|| {
    parse_catalog(include_str!("model-prices.md")).unwrap_or_else(|| {
        tracing::warn!("invalid model price catalog, disabling CNY estimates");
        Vec::new()
    })
});

fn rate(model: &str, input: i64, now_ms: i64) -> Option<&'static Rate> {
    // Beijing is UTC+8 year round. 1970-01-01 was a Thursday (Monday = 0).
    let hours = now_ms.div_euclid(3_600_000) + 8;
    let weekday = (hours.div_euclid(24) + 3).rem_euclid(7);
    let peak = weekday < 5 && matches!(hours.rem_euclid(24), 9..=11 | 14..=17);
    CATALOG
        .iter()
        .filter(|row| {
            row.minimum <= input
                && (!row.peak || peak)
                && row.models.split(',').any(|id| id.trim() == model)
        })
        .max_by_key(|row| (row.peak, row.minimum))
}

#[allow(clippy::cast_precision_loss)]
pub(super) fn estimate(model: &str, usage: Usage, now_ms: i64) -> Option<f64> {
    if !usage.cache_read_reported {
        return None;
    }
    let read = usage.cache_read_input_tokens;
    let written = usage.cache_creation_input_tokens;
    let long = usage.cache_long_write_tokens;
    let counts = [
        usage.input_tokens.checked_sub(read)?.checked_sub(written)?,
        read,
        written.checked_sub(long)?,
        long,
        usage.output_tokens,
    ];
    if counts.iter().any(|&count| count < 0) {
        return None;
    }
    let prices = rate(model, usage.input_tokens, now_ms)?.per_million;
    let cost = counts
        .into_iter()
        .zip(prices)
        .map(|(n, price)| n as f64 * price)
        .sum::<f64>()
        / 1_000_000.0;
    cost.is_finite().then_some(cost)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_matches_exact_ids_and_whole_request_tiers() {
        assert_eq!(CATALOG.len(), 18);
        for (id, minimum) in [
            ("gpt-6.3-astra", 272_001),
            ("anthropic/claude-haiku-5.5", 100_001),
            ("x-ai/grok-4.7", 200_000),
        ] {
            assert_eq!(rate(id, minimum - 1, 0).unwrap().minimum, 0);
            assert_eq!(rate(id, minimum, 0).unwrap().minimum, minimum);
        }
        assert!(rate("openrouter/anthropic/claude-fable-5.2", 100, 0).is_none());
        assert!(rate("unknown", 100, 0).is_none());
        assert!(parse_catalog("| a | 0 | inf | 3 | - | - | 1 |").is_none());
    }

    #[test]
    fn peak_pricing_follows_beijing_weekdays() {
        let monday = zk_db::time::parse_rfc3339_millis("2026-12-14T00:00:00+08:00").unwrap();
        for (hour, expected) in [
            (-15, false),
            (8, false),
            (9, true),
            (12, false),
            (14, true),
            (18, false),
        ] {
            assert_eq!(
                rate("deepseek-flash", 0, monday + hour * 3_600_000)
                    .unwrap()
                    .peak,
                expected
            );
        }
    }

    #[test]
    fn disjoint_price_components_and_missing_cache_are_preserved() {
        let mut usage = Usage {
            input_tokens: 100,
            output_tokens: 5,
            cache_read_input_tokens: 50,
            cache_creation_input_tokens: 30,
            cache_long_write_tokens: 10,
            cache_read_reported: true,
        };
        let expected = (200.0 + 25.0 + 250.0 + 200.0 + 150.0) / 1_000_000.0;
        assert_eq!(estimate("dashscope/qwen4-max", usage, 0), Some(expected));
        usage.cache_long_write_tokens = 31;
        assert_eq!(estimate("qwen4-max", usage, 0), None);
        usage.cache_long_write_tokens = 0;
        usage.cache_read_input_tokens = 71;
        assert_eq!(estimate("qwen4-max", usage, 0), None);
        usage.cache_read_input_tokens = 0;
        usage.cache_read_reported = false;
        assert_eq!(estimate("qwen4-max", usage, 0), None);
    }
}
