//! Extract traceable user requirements, without promoting examples inside code fences.

use std::collections::HashSet;

const LIMIT: usize = 20;
const OVERFLOW: &str = "部分要求超过逐项核验上限，请结合本轮原文复核其余要求";
const MAX_CLAUSE_CHARS: usize = 1_000;
const FALLBACK_CHARS: usize = 4_096;

fn prose_lines(text: &str) -> impl Iterator<Item = &str> {
    let mut fence = None;
    text.split(['\n', '\r']).filter_map(move |line| {
        let line = line.trim();
        if let Some((marker, minimum)) = fence {
            if line.len() >= minimum && line.trim_start_matches(marker).is_empty() {
                fence = None;
            }
            return None;
        }
        if line.starts_with("```") || line.starts_with("~~~") {
            // Both Markdown fence markers are ASCII. Shorter fences inside remain literal.
            let marker = char::from(line.as_bytes()[0]);
            fence = Some((marker, line.len() - line.trim_start_matches(marker).len()));
            return None;
        }
        (!line.is_empty() && !line.starts_with('#')).then_some(line)
    })
}

fn list_item(line: &str) -> Option<&str> {
    let content = if let Some(rest) = line.strip_prefix(['-', '*', '+', '•']) {
        rest.starts_with(char::is_whitespace).then_some(rest)?
    } else if line.starts_with("[ ] ") || line.starts_with("[x] ") || line.starts_with("[X] ") {
        line
    } else {
        let digits = line.bytes().take_while(u8::is_ascii_digit).count();
        if !(1..=3).contains(&digits) {
            return None;
        }
        let numbered = &line[digits..];
        let body = numbered.strip_prefix(['.', '、', ')', '．'])?;
        if numbered.starts_with(['.', '．'])
            && body.as_bytes().first().is_some_and(u8::is_ascii_digit)
        {
            return None;
        }
        body
    };
    let content = content.trim();
    Some(
        content
            .strip_prefix("[ ] ")
            .or_else(|| content.strip_prefix("[x] "))
            .or_else(|| content.strip_prefix("[X] "))
            .unwrap_or(content)
            .trim(),
    )
}

fn is_constraint(text: &str) -> bool {
    ["必须", "需要", "不要", "不得", "至少", "确保"]
        .iter()
        .any(|word| text.contains(word))
}

fn add(criteria: &mut Vec<String>, seen: &mut HashSet<String>, text: &str) {
    if text.is_empty()
        || text.starts_with('#')
        || text.chars().take(MAX_CLAUSE_CHARS + 1).count() > MAX_CLAUSE_CHARS
    {
        return;
    }
    let key = text
        .trim_end_matches(['。', '！', '？', '!', '?', '；', ';'])
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase();
    if !key.is_empty() && seen.insert(key) {
        criteria.push(text.to_owned());
    }
}

/// Prefer explicit list items, then independent prose constraints. Keep the original
/// spelling for the evidence lookup. A prose-only request keeps the engine's fallback.
pub(super) fn extract(text: &str) -> Vec<String> {
    let mut criteria = Vec::new();
    let mut seen = HashSet::new();
    let mut omitted = false;
    for item in prose_lines(text).filter_map(list_item) {
        omitted |= item.chars().count() > MAX_CLAUSE_CHARS;
        add(&mut criteria, &mut seen, item);
        if criteria.len() > LIMIT {
            criteria[LIMIT] = OVERFLOW.into();
            return criteria;
        }
    }
    let mut fallback = String::new();
    let mut remaining = FALLBACK_CHARS;
    for line in prose_lines(text) {
        let item = list_item(line);
        let line = item.unwrap_or(line);
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if criteria.is_empty() {
            omitted |= line.chars().count() + usize::from(!fallback.is_empty()) > remaining;
        }
        if criteria.is_empty() && remaining > 0 {
            if !fallback.is_empty() {
                fallback.push('\n');
                remaining -= 1;
            }
            for ch in line.chars().take(remaining) {
                fallback.push(ch);
                remaining -= 1;
            }
        }
        // A short list item already preserves its whole requirement. If the
        // item exceeded the clause cap, still look for short explicit rules.
        if item.is_some() && line.chars().take(MAX_CLAUSE_CHARS + 1).count() <= MAX_CLAUSE_CHARS {
            continue;
        }
        for clause in line.split_inclusive(['。', '！', '？', '!', '?', '；', ';']) {
            if is_constraint(clause) {
                omitted |= clause.chars().count() > MAX_CLAUSE_CHARS;
                add(&mut criteria, &mut seen, clause.trim());
                if criteria.len() > LIMIT {
                    criteria[LIMIT] = OVERFLOW.into();
                    return criteria;
                }
            }
        }
    }
    if criteria.is_empty() && !fallback.trim().is_empty() {
        criteria.push(fallback);
    }
    if omitted {
        criteria.push(OVERFLOW.into());
    }
    criteria
}

pub(super) fn records(
    run_id: &str,
    sources: Vec<String>,
    now: &str,
) -> Vec<zk_db::AcceptanceCriterionRecord> {
    sources
        .into_iter()
        .enumerate()
        .map(|(ordinal, source_text)| {
            let id = uuid::Uuid::new_v4().to_string();
            zk_db::AcceptanceCriterionRecord {
                criterion_id: if source_text == OVERFLOW {
                    format!("overflow-{id}")
                } else {
                    id
                },
                root_run_id: run_id.to_owned(),
                ordinal: i64::try_from(ordinal).unwrap_or(i64::MAX),
                criterion_type: "business".into(),
                source_text,
                status: "not_verified".into(),
                evidence_bundle_id: None,
                created_at: now.to_owned(),
                updated_at: now.to_owned(),
            }
        })
        .collect()
}

/// Only applied user input participates. New IDs invalidate in-flight reviews
/// as well as previous bindings, even when the updated request reuses words.
pub(super) async fn apply(
    db: &zk_db::Db,
    run_id: &str,
    additions: Vec<String>,
) -> Result<(), zk_db::DbError> {
    let Some(prior) = db.find_workbench(run_id).await? else {
        return Ok(());
    };
    let mut sources = prior
        .criteria
        .into_iter()
        .map(|r| r.source_text)
        .collect::<Vec<_>>();
    let mut omitted = sources.iter().any(|s| s == OVERFLOW);
    sources.retain(|s| s != OVERFLOW);
    for text in additions {
        // Do not discard prior obligations on ambiguous corrections.
        if [
            "替换全部要求：",
            "替换全部要求:",
            "replace all requirements:",
        ]
        .iter()
        .any(|prefix| text.trim_start().starts_with(prefix))
        {
            sources.clear();
            omitted = false;
        }
        for source in extract(&text) {
            if source == OVERFLOW || sources.len() >= LIMIT {
                omitted = true;
            } else if !sources.contains(&source) {
                sources.push(source);
            }
        }
    }
    if omitted {
        sources.push(OVERFLOW.into());
    }
    let now = zk_db::time::format_rfc3339_micros(zk_db::time::now_millis());
    db.replace_acceptance_criteria(run_id, &records(run_id, sources, &now))
        .await
}

#[cfg(test)]
mod tests {
    use super::extract;

    #[test]
    fn merges_prose_constraints_and_lists_without_rewriting_or_duplicate_evidence() {
        assert_eq!(
            extract(
                "请修改页面。不得混入旧成果。普通背景。\r\n- 保留全部内容\r1. 支持搜索\n不得混入旧成果。确保通过验证！"
            ),
            [
                "保留全部内容",
                "支持搜索",
                "不得混入旧成果。",
                "确保通过验证！"
            ]
        );
        assert_eq!(
            extract(
                "+ [ ] 必须保持 API   稳定\n[x] 必须保持 api 稳定。\n2．核对账单\n3)支持 UTF-8\n4、保留原图\n• 使用 SQLite\n需要测试；不要发布！至少 2 项。"
            ),
            [
                "必须保持 API   稳定",
                "核对账单",
                "支持 UTF-8",
                "保留原图",
                "使用 SQLite",
                "需要测试；",
                "不要发布！",
                "至少 2 项。"
            ]
        );
    }

    #[test]
    fn ignores_headings_examples_dates_versions_and_decimals() {
        let request = "# 必须忽略这个标题\n3.14%\n2026.12.20\n127.0.0.1\n````md\n- 隐藏\n```\n不得提取\n````\n~~~js\n+ 示例\n~~~\n- 真实要求";
        assert_eq!(extract(request), ["真实要求"]);
        assert!(extract("```\n- 不能当作要求\n```").is_empty());
        assert_eq!(
            extract("帮我检查这个页面\n~~~\n必须忽略\n~~~"),
            ["帮我检查这个页面"]
        );
    }

    #[test]
    fn bounds_count_and_fallback_by_unicode_scalars() {
        let text = (0..25)
            .map(|n| format!("- 项目{n}"))
            .collect::<Vec<_>>()
            .join("\n");
        let items = extract(&text);
        assert_eq!(items.len(), 21);
        assert_eq!(items[20], super::OVERFLOW);
        assert_eq!(items[19], "项目19");
        assert_eq!(
            extract(&"中".repeat(5_000)),
            ["中".repeat(4_096), super::OVERFLOW.to_owned()]
        );
        assert_eq!(
            extract(&format!("- {}", "中".repeat(5_000))),
            ["中".repeat(4_096), super::OVERFLOW.to_owned()]
        );
        assert_eq!(
            extract(&format!("- {}。不得推送。", "中".repeat(1_001))),
            ["不得推送。", super::OVERFLOW]
        );
        assert!(extract(" ").is_empty());
    }
    #[tokio::test]
    async fn applied_input_refreshes_review_identity_and_retains_the_original_request() {
        let db = zk_db::Db::open_in_memory().unwrap();
        let session = db.create_session("m", "/tmp/test").await.unwrap();
        let user = db
            .append_message(
                &session.id,
                zk_db::NewMessage {
                    role: zk_db::MessageRole::User,
                    content: vec![zk_db::StoredBlock::Text {
                        text: "- 运行测试".into(),
                    }],
                    meta: None,
                    input_tokens: 0,
                    output_tokens: 0,
                    stop_reason: None,
                },
            )
            .await
            .unwrap();
        db.start_run("run", &session.id, None, Some("query"), "m")
            .await
            .unwrap();
        let now = "2026-08-22T00:00:00.000000Z";
        let before = super::records("run", extract("- 运行测试"), now);
        db.initialize_workbench(
            &zk_db::WorkbenchBindingRecord {
                root_run_id: "run".into(),
                request_message_id: user.id.clone(),
                result_message_id: None,
                created_at: now.into(),
                updated_at: now.into(),
            },
            &before,
        )
        .await
        .unwrap();
        super::apply(&db, "run", vec!["- 补充截图".into()])
            .await
            .unwrap();
        let after = db.find_workbench("run").await.unwrap().unwrap();
        assert_eq!(after.binding.request_message_id, user.id);
        assert_eq!(after.criteria.len(), 2);
        assert_ne!(before[0].criterion_id, after.criteria[0].criterion_id);
        assert_eq!(after.criteria[1].source_text, "补充截图");
        super::apply(&db, "run", vec!["替换全部要求：\n- 仅审查".into()])
            .await
            .unwrap();
        let after = db.find_workbench("run").await.unwrap().unwrap();
        assert_eq!(after.criteria.len(), 1);
        assert_eq!(after.criteria[0].source_text, "仅审查");
    }
}
