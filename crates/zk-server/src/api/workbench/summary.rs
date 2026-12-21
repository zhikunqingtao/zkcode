//! Extract only explicit answer sections. The original assistant message is retained.
use regex::Regex;
use serde_json::{Value, json};
use std::sync::LazyLock;

static HEADING: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^ {0,3}#{1,6}\s+(.+)$").expect("heading regex"));
static LIST: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(?:[-*+]\s+|[0-9]{1,3}[.)、．]\s*)(.+)$").expect("list regex"));

#[derive(Clone, Copy, PartialEq, Eq)]
enum Section {
    Other,
    Done,
    Issues,
    Next,
}

fn section(raw: &str) -> Section {
    let title = raw
        .replace(['*', '_', '`', '：', ':'], "")
        .trim()
        .to_lowercase();
    let has = |words: &[&str]| words.iter().any(|w| title.contains(w));
    if has(&[
        "问题",
        "风险",
        "未完成",
        "限制",
        "待解决",
        "失败",
        "未交付",
        "未解决",
        "待确认",
        "issues",
        "risks",
        "limitations",
        "incomplete",
        "not completed",
    ]) {
        Section::Issues
    } else if has(&["下一步", "建议", "后续", "next steps", "follow-up"]) {
        Section::Next
    } else if has(&[
        "已完成",
        "完成内容",
        "改动",
        "结果",
        "交付",
        "completed",
        "changes",
        "results",
        "deliverables",
    ]) {
        Section::Done
    } else {
        Section::Other
    }
}

fn unmarked(text: &str) -> &str {
    let text = text.trim();
    for marker in [
        "[skeleton]",
        "[final]",
        "[content compressed by system]",
        "[content truncated by system]",
    ] {
        if text
            .get(..marker.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(marker))
        {
            return text[marker.len()..].trim_start();
        }
    }
    text
}

pub(super) fn structured_summary(result: Option<&str>) -> Value {
    let mut conclusion = Vec::new();
    let mut completed = Vec::new();
    let mut issues = Vec::new();
    let mut next = Vec::new();
    let mut target = Section::Other;
    let mut end_intro = false;
    let mut last = Vec::new();
    let mut fence: Option<(char, usize)> = None;
    for line in unmarked(result.unwrap_or_default()).lines() {
        let text = line.trim();
        if let Some((mark, width)) = fence {
            if text.len() >= width && text.chars().all(|c| c == mark) {
                fence = None;
            }
            continue;
        }
        if let Some(mark @ ('`' | '~')) = text.chars().next() {
            let width = text.chars().take_while(|c| *c == mark).count();
            if width >= 3 {
                fence = Some((mark, width));
                end_intro |= !conclusion.is_empty();
                last.clear();
                continue;
            }
        }
        if let Some(h) = HEADING.captures(line) {
            target = section(&h[1]);
            end_intro |= !conclusion.is_empty() || target != Section::Other;
            last.clear();
            continue;
        }
        if text.is_empty() {
            end_intro |= !conclusion.is_empty();
            if !last.is_empty() {
                last.push("");
            }
            continue;
        }
        let item = LIST.captures(text);
        let value = item
            .as_ref()
            .map_or(text, |m| m.get(1).expect("list item").as_str().trim());
        if item.is_some() || text.starts_with(['#', '>', '|']) {
            end_intro |= !conclusion.is_empty();
            last.clear();
            if text.starts_with(['#', '>', '|']) {
                continue;
            }
        } else {
            if !end_intro {
                conclusion.push(text);
            }
            if last.last() == Some(&"") {
                last.clear();
            }
            last.push(text);
        }
        match target {
            Section::Done => completed.push(value),
            Section::Issues => issues.push(value),
            Section::Next => next.push(value),
            Section::Other => {}
        }
    }
    let question = last.join(" ");
    let question = question.trim_end();
    if next.is_empty() && target == Section::Other && question.ends_with(['?', '？']) {
        next.push(question);
    }
    json!({"conclusion": (!conclusion.is_empty()).then(||conclusion.join(" ")), "completed": completed, "issues": issues, "nextSteps": next})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn separates_sections_from_fenced_examples_and_negation() {
        let view = structured_summary(Some(
            "[FINAL] 已交付第一版。\n请查阅。\n\n## **已完成**\n- 文件\n```rust\n## 下一步\n- 示例\n```\n## 未完成的交付\n1． 导出\n## 下一步\n* 验收\n## 无关\n- 无关",
        ));
        assert_eq!(
            view,
            json!({"conclusion":"已交付第一版。 请查阅。","completed":["文件"],"issues":["导出"],"nextSteps":["验收"]})
        );
    }
    #[test]
    fn prose_is_not_a_checklist_and_trailing_question_is_preserved() {
        let view = structured_summary(Some(
            "[content compressed by system] 摘要\n\n一般正文。\n\n请确认吗？",
        ));
        assert_eq!(
            view,
            json!({"conclusion":"摘要","completed":[],"issues":[],"nextSteps":["请确认吗？"]})
        );
        let empty = structured_summary(None);
        assert_eq!(
            structured_summary(Some("~~~text\n## 结果\n- 代码\n是否操作？\n~~~")),
            empty
        );
        assert_eq!(
            structured_summary(Some("## Changes\n+ Work\n## Risks\n- Pending"))["completed"],
            json!(["Work"])
        );
    }
}
