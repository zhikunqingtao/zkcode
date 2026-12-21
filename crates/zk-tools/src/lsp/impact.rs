//! Estimate direct call edges for an edit range using the current document snapshot.
//! The report never authorizes a write, and an unavailable hierarchy is not zero impact.
use super::Peer;
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path, time::Duration};
use tokio_util::sync::CancellationToken;

const MAX_SYMBOLS: usize = 16;
const MAX_CALLERS: usize = 256;
const MAX_PREVIEW: usize = 3;
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy)]
pub(super) struct Lines {
    first: u64,
    last: u64,
}

impl Lines {
    pub(super) fn parse(input: &Value, text: &str) -> Result<Self, String> {
        let first = input["line"].as_u64().ok_or("LSP_LINE_REQUIRED")?;
        let last = match input.get("endLine") {
            Some(value) => value.as_u64().ok_or("LSP_RANGE_INVALID")?,
            None => first,
        };
        if first == 0 || first > last || last > text.split('\n').count() as u64 {
            return Err("LSP_RANGE_INVALID".into());
        }
        Ok(Self {
            first: first - 1,
            last: last - 1,
        })
    }

    fn overlaps(self, range: &Value) -> Result<bool, String> {
        let start = coordinates(&range["start"])?;
        let end = coordinates(&range["end"])?;
        if end < start {
            return Err("LSP_SYMBOL_RANGE_INVALID".into());
        }
        // Protocol ranges are end-exclusive, including at column zero on a new line.
        Ok(u64::from(start.0) <= self.last && (u64::from(end.0), end.1) > (self.first, 0))
    }
}

type Position = (u32, u32);
fn coordinates(position: &Value) -> Result<Position, String> {
    let parse = |key: &str| {
        position[key]
            .as_u64()
            .and_then(|number| u32::try_from(number).ok())
            .ok_or_else(|| "LSP_SYMBOL_POSITION_INVALID".to_owned())
    };
    Ok((parse("line")?, parse("character")?))
}

struct Target<'a> {
    name: &'a str,
    line: u32,
    character: u32,
}

fn targets<'a>(
    document: &'a Value,
    uri: &str,
    lines: Lines,
) -> Result<(Vec<Target<'a>>, bool), String> {
    let mut found = Vec::new();
    let mut positions = BTreeSet::new();
    let mut stack = vec![document.as_array().ok_or("LSP_SYMBOLS_UNAVAILABLE")?.iter()];
    while let Some(level) = stack.last_mut() {
        let Some(symbol) = level.next() else {
            stack.pop();
            continue;
        };
        if let Some(children) = symbol["children"].as_array() {
            stack.push(children.iter());
        }
        // Method, constructor, function. Other kinds need no call hierarchy.
        if !matches!(symbol["kind"].as_u64(), Some(6 | 9 | 12)) {
            continue;
        }
        let range = match symbol.get("location") {
            Some(location) if location["uri"] == uri => &location["range"],
            Some(_) => return Err("LSP_SYMBOL_FILE_MISMATCH".into()),
            None => &symbol["range"],
        };
        if !lines.overlaps(range)? {
            continue;
        }
        let (line, character) =
            coordinates(&symbol.get("selectionRange").unwrap_or(range)["start"])?;
        if !positions.insert((line, character)) {
            continue;
        }
        if found.len() == MAX_SYMBOLS {
            return Ok((found, true));
        }
        let name = symbol["name"].as_str().ok_or("LSP_SYMBOL_NAME_INVALID")?;
        found.push(Target {
            name,
            line,
            character,
        });
    }
    Ok((found, false))
}

#[derive(Default)]
struct Callers {
    positions: BTreeSet<(std::path::PathBuf, Position)>,
    examples: Vec<Value>,
    incomplete: bool,
}

impl Callers {
    fn from_response(response: &Value, workspace: &Path) -> Result<Self, String> {
        let mut callers = Self::default();
        let Some(items) = response.as_array() else {
            callers.incomplete = true;
            return Ok(callers);
        };
        callers.incomplete = items.len() > MAX_CALLERS;
        let in_scope = |path: &std::path::PathBuf| {
            path.strip_prefix(workspace)
                .is_ok_and(crate::safe_file::searchable_relative_file)
        };
        for call in items.iter().take(MAX_CALLERS) {
            let from = &call["from"];
            let path = from["uri"]
                .as_str()
                .and_then(|uri| url::Url::parse(uri).ok())
                .and_then(|url| url.to_file_path().ok())
                .filter(in_scope)
                .and_then(|file| file.canonicalize().ok())
                .filter(in_scope)
                .filter(|file| file.is_file());
            let Some(path) = path else {
                callers.incomplete = true;
                continue;
            };
            let pos = coordinates(&from["selectionRange"]["start"])?;
            if callers.positions.insert((path.clone(), pos)) && callers.examples.len() < MAX_PREVIEW
            {
                callers.examples.push(json!({
                    "file":path.strip_prefix(workspace).ok(),
                    "line":u64::from(pos.0)+1,
                    "name":from["name"].as_str().map(display_name)
                }));
            }
        }
        Ok(callers)
    }
}

fn display_name(name: &str) -> String {
    name.chars()
        .filter(|ch| !ch.is_control())
        .take(160)
        .collect()
}

fn risk(count: usize, complete: bool) -> &'static str {
    match count {
        _ if !complete => "UNKNOWN",
        0..=4 => "LOW",
        5..=20 => "MEDIUM",
        _ => "HIGH",
    }
}

pub(super) async fn analyze(
    peer: &Peer,
    cancel: &CancellationToken,
    uri: &str,
    workspace: &Path,
    lines: Lines,
) -> Result<Value, String> {
    let document = peer
        .request(
            "textDocument/documentSymbol",
            json!({"textDocument":{"uri":uri}}),
            CALL_TIMEOUT,
            cancel,
        )
        .await?;
    let (selected, truncated) = targets(&document, uri, lines)?;
    let mut complete = !truncated && !selected.is_empty();
    let mut symbols = Vec::with_capacity(selected.len());
    let mut total = 0;
    let mut unique = BTreeSet::new();
    for target in selected {
        let prepared = peer.request("textDocument/prepareCallHierarchy",
            json!({"textDocument":{"uri":uri},"position":{"line":target.line,"character":target.character}}),
            CALL_TIMEOUT, cancel).await?;
        // Never send unrelated server locations or arbitrary server state to the model.
        let callers = match prepared.as_array().map(Vec::as_slice) {
            Some([item])
                if item["uri"] == uri
                    && coordinates(&item["selectionRange"]["start"])?
                        == (target.line, target.character) =>
            {
                let response = peer
                    .request(
                        "callHierarchy/incomingCalls",
                        json!({"item":item}),
                        CALL_TIMEOUT,
                        cancel,
                    )
                    .await?;
                Callers::from_response(&response, workspace)?
            }
            _ => Callers {
                incomplete: true,
                ..Callers::default()
            },
        };
        complete &= !callers.incomplete;
        total += callers.positions.len();
        symbols.push(json!({"name": display_name(target.name), "line":u64::from(target.line)+1,
            "callerCount":callers.positions.len(), "complete":!callers.incomplete, "examples":callers.examples}));
        unique.extend(callers.positions);
    }
    Ok(json!({
        "startLine":lines.first + 1, "endLine":lines.last + 1,
        "scope":"Static direct workspace calls reported by the language server. Counts are per target, not runtime coverage.",
        "symbols":symbols,"symbolLimit":MAX_SYMBOLS,"truncated":truncated,"complete":complete,
        "totalCallerCount":total, "distinctCallerCount":unique.len(),"riskLevel":risk(total,complete),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_ranges_are_one_based_and_end_inclusive() {
        let lines = Lines::parse(&json!({"line":2, "endLine":3}), "a\nb\nc").unwrap();
        let range = |first, last, end_column| {
            json!({
                "start":{"line":first,"character":0}, "end":{"line":last,"character":end_column}
            })
        };
        assert!(!lines.overlaps(&range(0, 1, 0)).unwrap());
        assert!(lines.overlaps(&range(0, 1, 1)).unwrap());
        assert!(lines.overlaps(&range(2, 2, 1)).unwrap());
        assert!(!lines.overlaps(&range(3, 4, 1)).unwrap());
        for invalid in [
            json!({}),
            json!({"line":0}),
            json!({"line":2, "endLine":1}),
            json!({"line":4}),
        ] {
            assert!(Lines::parse(&invalid, "a\nb\nc").is_err());
        }
    }

    #[test]
    fn nested_ranges_use_the_name_position_once_and_report_limits() {
        let function = |column| {
            json!({"kind":6, "name":"method",
            "range":{"start":{"line":0,"character":0}, "end":{"line":3,"character":0}},
            "selectionRange":{"start":{"line":0,"character":column}}})
        };
        let body = json!([{"kind":5, "name":"class", "children":[function(9),function(9)]}]);
        let lines = Lines { first: 2, last: 2 };
        let (selected, capped) = targets(&body, "file:///fixture", lines).unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].line, 0);
        assert_eq!(selected[0].character, 9);
        assert!(!capped);
        let many = Value::Array((0..=MAX_SYMBOLS).map(function).collect());
        assert!(targets(&many, "file:///fixture", lines).unwrap().1);
    }

    #[test]
    fn caller_filter_removes_external_locations_and_deduplicates_per_symbol() {
        let workspace = std::env::temp_dir().join(format!("zk-impact-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&workspace).unwrap();
        let workspace = workspace.canonicalize().unwrap();
        let file = workspace.join("调用.ts");
        std::fs::write(&file, "").unwrap();
        let uri = url::Url::from_file_path(&file).unwrap();
        let protected = workspace.join("token.json");
        std::fs::write(&protected, "").unwrap();
        let hidden = url::Url::from_file_path(&protected).unwrap();
        let caller = |uri: &str| json!({"from":{"name":"f","uri":uri,"selectionRange":{"start":{"line":3,"character":0}}}});
        let calls = json!([
            caller(uri.as_str()),
            caller(uri.as_str()),
            caller(hidden.as_str()),
            caller("file:///etc/hosts")
        ]);
        let callers = Callers::from_response(&calls, &workspace).unwrap();
        assert_eq!(callers.positions.len(), 1);
        assert_eq!(
            callers.examples,
            vec![json!({"name":"f","file":"调用.ts","line":4})]
        );
        assert!(callers.incomplete);
        assert!(
            Callers::from_response(&Value::Null, &workspace)
                .unwrap()
                .incomplete
        );
        std::fs::remove_dir_all(workspace).unwrap();
    }

    #[test]
    fn applies_thresholds_only_to_complete_results() {
        assert_eq!(risk(0, false), "UNKNOWN");
        assert_eq!(risk(25, false), "UNKNOWN");
        assert_eq!(risk(4, true), "LOW");
        assert_eq!(risk(5, true), "MEDIUM");
        assert_eq!(risk(20, true), "MEDIUM");
        assert_eq!(risk(21, true), "HIGH");
    }
}
