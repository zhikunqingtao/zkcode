//! Durable chat activities and isolated UI reviews. Raw business row helpers are
//! separate from the public history projection and never used for bind or REST.

use base64::Engine as _;
use rusqlite::types::ValueRef;
use rusqlite::{Row, params};
use serde_json::{Map, Value};

use crate::Db;
use crate::error::DbError;

/// Blob 列的编码引擎（防御性：`activities` 表无 BLOB 列，仅为覆盖
/// `queryForList` 的全类型分支——与 `cursor.rs` 同款 STANDARD）。
const BLOB_ENGINE: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

/// `SQLite` 动态列值 → JSON（旧 `queryForList` 的列值装箱）：`NULL` 返回
/// `None`（由调用方剥离键，对齐 `NON_NULL`）。
fn value_ref_to_json(value: ValueRef<'_>) -> Option<Value> {
    match value {
        ValueRef::Null => None,
        ValueRef::Integer(int) => Some(Value::from(int)),
        ValueRef::Real(real) => Some(Value::from(real)),
        ValueRef::Text(bytes) => Some(Value::from(String::from_utf8_lossy(bytes).into_owned())),
        ValueRef::Blob(bytes) => Some(Value::from(BLOB_ENGINE.encode(bytes))),
    }
}

/// 行 → JSON 对象（键 = `snake_case` 列名，null 列剥离）。
fn row_to_json_object(
    conn: &rusqlite::Connection,
    session: &str,
    row: &Row<'_>,
    columns: &[String],
) -> rusqlite::Result<Value> {
    let mut object = Map::with_capacity(columns.len());
    for (index, name) in columns.iter().enumerate() {
        if let Some(json) = value_ref_to_json(row.get_ref(index)?) {
            let json = if matches!(
                name.as_str(),
                "summary" | "tool_result_json" | "changed_files_json" | "insight_json"
            ) {
                match json {
                    Value::String(text) => {
                        Value::String(crate::content::load_row_text(conn, session, text)?)
                    }
                    other => other,
                }
            } else {
                json
            };
            object.insert(name.clone(), json);
        }
    }
    Ok(Value::Object(object))
}

/// Load one bounded activity page on an existing read transaction.
///
/// Keeping this helper inside the database crate lets compound projections (for
/// example the Workbench snapshot) reuse the exact legacy row shape without
/// opening a second reader and observing a different WAL snapshot.
pub(crate) fn load_activities_by_session_paged_in_snapshot(
    conn: &rusqlite::Connection,
    session_id: &str,
    offset: i64,
    limit: i64,
) -> Result<Vec<Value>, DbError> {
    let mut stmt = conn.prepare(
        "SELECT * FROM activities WHERE session_id = ?1 \
         ORDER BY timestamp DESC LIMIT ?2 OFFSET ?3",
    )?;
    let columns: Vec<String> = stmt.column_names().into_iter().map(str::to_owned).collect();
    let rows = stmt
        .query_map(params![session_id, limit, offset], |row| {
            row_to_json_object(conn, session_id, row, &columns)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

impl Db {
    /// 旧 `ActivityRepository.countBySessionId`（`SELECT COUNT(*) FROM
    /// activities WHERE session_id = ?`）：会话活动总数。只读路径。
    ///
    /// # Errors
    /// 底层查询失败时返回 [`DbError`]。
    pub async fn count_activities_by_session(&self, session_id: &str) -> Result<i64, DbError> {
        let session_id = session_id.to_owned();
        self.with_reader(move |conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM activities WHERE session_id = ?1",
                params![session_id],
                |row| row.get::<_, i64>(0),
            )
            .map_err(Into::into)
        })
        .await
    }

    /// 旧 `ActivityRepository.findBySessionIdPaged`（`SELECT * FROM activities
    /// WHERE session_id = ? ORDER BY timestamp DESC LIMIT ? OFFSET ?`）：
    /// 时间倒序分页。返回逐行 JSON 对象（旧 `queryForList` 形状）。只读路径。
    ///
    /// 参数绑定序与旧源一致：`session_id` / `limit` / `offset`（`LIMIT` 在
    /// `OFFSET` 之前）。
    ///
    /// # Errors
    /// 底层查询失败时返回 [`DbError`]。
    pub async fn find_activities_by_session_paged(
        &self,
        session_id: &str,
        offset: i64,
        limit: i64,
    ) -> Result<Vec<Value>, DbError> {
        let session_id = session_id.to_owned();
        self.with_reader(move |conn| {
            load_activities_by_session_paged_in_snapshot(conn, &session_id, offset, limit)
        })
        .await
    }
}

// Materialize only review annotations. Neither binding a session nor reporting
// a result from a browser establishes that a tool actually ran.
const ROOT_TOOLS: &str = "
    FROM sessions s
    JOIN run_envelopes r ON r.session_id=s.id AND r.parent_run_id IS NULL
    JOIN tasks t ON t.id=r.task_id AND t.session_id=s.id AND t.parent_task_id IS NULL
    JOIN tool_invocations i ON i.run_id=r.id AND i.task_id=t.id
    WHERE s.id=?1 AND s.kind='root' AND s.content_retention='persistent'
      AND t.task_type='agent' AND i.invocation_kind='tool' AND i.terminal_at IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM tasks m WHERE m.session_id=s.id
                      AND m.parent_task_id IS NULL AND m.task_type='mcp')";

/// A page of root chat tool receipts, ordered by completion and invocation id.
#[derive(Clone, Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityPage {
    /// Small UI summaries. Never contains command lines, inputs or raw results.
    pub activities: Vec<Value>,
    /// Number of eligible receipts at this read boundary, before the cursor.
    pub total: i64,
    /// The last invocation id is a continuation cursor only when this is true.
    pub has_more: bool,
}

fn operation_type(tool: &str) -> &'static str {
    match tool {
        "Edit" | "MultiEdit" | "NotebookEdit" | "ApplyPatch" => "file_edit",
        "Write" => "file_create",
        "Bash" | "PowerShell" => "command_execute",
        "VerifyJourney" => "test_run",
        "GitCommit" => "git_commit",
        _ => "unknown",
    }
}

fn project_tool(
    conn: &rusqlite::Connection,
    session: &str,
    row: &Row<'_>,
) -> Result<Value, DbError> {
    use crate::time::parse_rfc3339_millis;
    let invocation: String = row.get("invocation_id")?;
    let run: String = row.get("run_id")?;
    let tool_use: String = row.get("tool_use_id")?;
    let name: String = row.get("tool_name")?;
    let status: String = row.get("status")?;
    let end = parse_rfc3339_millis(&row.get::<_, String>("terminal_at")?);
    let start = row
        .get::<_, Option<String>>("started_at")?
        .as_deref()
        .and_then(parse_rfc3339_millis);
    let label = match status.as_str() {
        "succeeded" => "调用完成",
        "cancelled" => "已取消",
        "interrupted" => "已中断",
        _ => "调用失败",
    };
    // A multi-check bundle names only the first completed invocation as its
    // witness. Every subsequent check owns an item in that same bundle. Keep
    // the group's current verdict separate from the immutable step outcome.
    let (decision, file_count, bundle_id, verdict, item_status) = conn
        .prepare_cached(
            "WITH latest AS (
                SELECT b.bundle_id,b.verdict,b.kind FROM evidence_bundles b
                WHERE b.run_id=?3 AND b.session_id=?2 AND b.origin='machine'
                  AND (b.producer_invocation_id=?1 OR EXISTS (
                    SELECT 1 FROM evidence_items e
                    WHERE e.bundle_id=b.bundle_id AND e.producer_invocation_id=?1))
                ORDER BY b.created_at DESC,b.bundle_id DESC LIMIT 1
             ), steps AS (
                SELECT CASE WHEN e.type='engineering_check' AND json_valid(e.meta_json)
                            THEN json_extract(e.meta_json,'$.status') END AS outcome
                FROM latest b JOIN evidence_items e ON e.bundle_id=b.bundle_id
                WHERE b.kind='engineering_verification' AND e.producer_invocation_id=?1
             )
             SELECT (SELECT decision FROM activities
                WHERE id='review:'||?1 AND session_id=?2 AND operation_type='tool_review'),
             (SELECT COUNT(*) FROM artifact_manifests m JOIN artifact_entries a USING(manifest_id)
                WHERE m.run_id=?3 AND m.session_id=?2 AND a.producer_invocation_id=?1
                  AND a.state IN ('sealed','integrity_verified','content_verified')),
             (SELECT bundle_id FROM latest),
             (SELECT COALESCE((SELECT v.verdict FROM evidence_verdict_events v
                        WHERE v.bundle_id=b.bundle_id ORDER BY v.version DESC LIMIT 1),b.verdict)
                FROM latest b),
             (SELECT MIN(outcome) FROM steps
                HAVING COUNT(*)=1 AND MIN(outcome) IN ('pass','fail','skip'))",
        )?
        .query_row(params![invocation, session, run], |r| {
            Ok((
                r.get::<_, Option<String>>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, Option<String>>(4)?,
            ))
        })?;
    // Tool use ids are provider-assigned and can repeat across Runs.
    let mut item = serde_json::json!({
        "id":format!("tool:{run}:{tool_use}"),"runId":run,"invocationId":invocation,
        "sessionId":session,"toolName":name,"operationType": operation_type(&name),
        "summary":format!("{name} · {label}"),"timestamp":end.or(start).unwrap_or_default(),
        "status":if status=="succeeded" {"completed"} else {"error"},
        "executionStatus":status,"cleanupStatus":row.get::<_,String>("cleanup_status")?,
        "fileCount":file_count,"changedFiles":[]
    });
    if let Some(ms) = end
        .zip(start)
        .and_then(|(a, b)| a.checked_sub(b))
        .filter(|&n| n >= 0)
    {
        item["duration"] = ms.into();
    }
    if let Some(value) = decision.filter(|v| matches!(v.as_str(), "approved" | "rejected")) {
        item["decision"] = value.into();
    }
    if let (Some(bundle), Some(value)) = (bundle_id, verdict) {
        item["evidenceBundleId"] = bundle.into();
        item["evidenceVerdict"] = value.into();
        if let Some(outcome) = item_status {
            item["evidenceItemStatus"] = outcome.into();
        }
    }
    Ok(item)
}

pub(crate) fn history_in_snapshot(
    conn: &rusqlite::Connection,
    session: &str,
    before: Option<&str>,
    offset: i64,
    limit: i64,
) -> Result<ActivityPage, DbError> {
    use rusqlite::OptionalExtension as _;
    let count = conn.query_row(&format!("SELECT COUNT(*) {ROOT_TOOLS}"), [session], |r| {
        r.get(0)
    })?;
    // Resolve the anchor inside the same scope. A stale or foreign cursor must
    // never silently start the stream over, even when the session is empty.
    let anchor = if let Some(id) = before {
        let sql = format!("SELECT i.terminal_at {ROOT_TOOLS} AND i.invocation_id=?2");
        Some(
            conn.query_row(&sql, params![session, id], |r| r.get::<_, String>(0))
                .optional()?
                .ok_or_else(|| DbError::Validation("Invalid activity cursor".into()))?,
        )
    } else {
        None
    };
    let limit = limit.clamp(1, 100);
    let sql = format!(
        "SELECT i.invocation_id,i.run_id,i.tool_use_id,substr(i.tool_name,1,160) tool_name,
            i.status,i.cleanup_status,i.terminal_at,i.started_at
         {ROOT_TOOLS}
         AND (?2 IS NULL OR (julianday(i.terminal_at),i.invocation_id)<(julianday(?2),?3))
         ORDER BY julianday(i.terminal_at) DESC,i.invocation_id DESC LIMIT ?4 OFFSET ?5"
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(params![session, anchor, before, limit + 1, offset.max(0)])?;
    let mut page = ActivityPage {
        total: count,
        ..ActivityPage::default()
    };
    while let Some(row) = rows.next()? {
        if i64::try_from(page.activities.len()).unwrap_or(i64::MAX) == limit {
            page.has_more = true;
            break;
        }
        page.activities.push(project_tool(conn, session, row)?);
    }
    Ok(page)
}

impl Db {
    /// Read the same durable history used for WebSocket restore, with keyset pagination.
    ///
    /// # Errors
    /// Returns an error for invalid anchors or failed database reads.
    pub async fn session_activity_page(
        &self,
        session: &str,
        before: Option<String>,
        offset: i64,
        limit: i64,
    ) -> Result<ActivityPage, DbError> {
        let session = session.to_owned();
        self.with_reader(move |conn| {
            let tx = conn.transaction()?;
            let page = history_in_snapshot(&tx, &session, before.as_deref(), offset, limit)?;
            tx.commit()?;
            Ok(page)
        })
        .await
    }

    /// Record a UI review only. Never grants permission or changes execution state.
    ///
    /// # Errors
    /// Returns an error for invalid decisions or failed database writes.
    pub async fn review_activity(
        &self,
        session: String,
        id: String,
        decision: &'static str,
    ) -> Result<bool, DbError> {
        if !matches!(decision, "approved" | "rejected") {
            return Err(DbError::Validation("Invalid review".into()));
        }
        self.with_writer(move|conn|{
            let now=crate::time::now_millis();
            let stamp=crate::time::format_rfc3339_micros(now);
            let n=if let Some(key)=id.strip_prefix("tool:"){
                let Some((run,tool_use))=key.split_once(':') else {return Ok(false)};
                let sql=format!(
                    "INSERT INTO activities(id,session_id,operation_type,summary,status,timestamp,decision,created_at,updated_at)
                     SELECT 'review:'||i.invocation_id,s.id,'tool_review','','completed',?4,?5,?6,?6
                     {ROOT_TOOLS} AND r.id=?2 AND i.tool_use_id=?3
                     ON CONFLICT(id) DO UPDATE SET decision=excluded.decision, updated_at=excluded.updated_at
                     WHERE activities.session_id=excluded.session_id AND activities.operation_type='tool_review'"
                );
                conn.execute(&sql,params![session,run,tool_use,now,decision,stamp])?
            } else {
                conn.execute(
                    "UPDATE activities SET decision=?1,updated_at=?2 WHERE id=?3 AND session_id=?4
                    AND operation_type NOT IN ('swarm_state','tool_review')
                    AND EXISTS(SELECT 1 FROM sessions WHERE id=?4 AND kind='root' AND content_retention='persistent')",
                    params![decision,stamp,id,session])?
            };
            Ok(n==1)
        }).await
    }
}

#[cfg(test)]
mod tests {
    use crate::Db;

    #[tokio::test]
    async fn history_does_not_infer_a_step_from_ambiguous_invalid_or_unrelated_evidence() {
        let db = Db::open_in_memory().unwrap();
        let session = db.create_session("model", "/tmp").await.unwrap().id;
        db.start_run(
            "checks",
            &session,
            None,
            Some(crate::run::AGENT_TYPE_QUERY),
            "model",
        )
        .await
        .unwrap();
        db.with_writer(|conn| {
            conn.execute_batch(
                r#"WITH names(id) AS (VALUES('duplicate'),('broken'),('other'),('unknown'),('absent'))
                   INSERT INTO tool_invocations(invocation_id,task_id,run_id,tool_use_id,
                       tool_name,status,input_json,terminal_at,created_at,updated_at)
                   SELECT names.id,r.task_id,r.id,names.id,'Bash','succeeded','{}',
                          '2026-01-01T00:00:01Z','now','now'
                     FROM names JOIN run_envelopes r ON r.id='checks';
                   INSERT INTO evidence_bundles(bundle_id,session_id,kind,origin,verdict,
                       producer_invocation_id,created_at,run_id)
                   SELECT 'bundle',session_id,'engineering_verification','machine','failed',
                          'duplicate','2026-01-01T00:00:02Z',id FROM run_envelopes WHERE id='checks';
                   INSERT INTO evidence_items(id,bundle_id,producer_invocation_id,type,meta_json) VALUES
                      ('1','bundle','duplicate','engineering_check','{"status":"pass"}'),
                      ('2','bundle','duplicate','engineering_check','{"status":"fail"}'),
                      ('3','bundle','broken','engineering_check','{'),
                      ('4','bundle','other','other','{"status":"pass"}'),
                      ('5','bundle','unknown','engineering_check','{"status":"unexpected"}');"#,
            )?;
            Ok(())
        }).await.unwrap();
        let page = db
            .session_activity_page(&session, None, 0, 50)
            .await
            .unwrap();
        assert_eq!(page.total, 5);
        for item in &page.activities {
            assert!(item.get("evidenceItemStatus").is_none());
            if item["invocationId"] == "absent" {
                assert!(item.get("evidenceBundleId").is_none());
                assert!(item.get("evidenceVerdict").is_none());
            } else {
                assert_eq!(item["evidenceBundleId"], "bundle");
                assert_eq!(item["evidenceVerdict"], "failed");
            }
        }
    }

    /// 直连布数：建一条会话 + 若干活动行。
    async fn seeded() -> (Db, String) {
        let db = Db::open_in_memory().expect("db");
        let session = db
            .create_session("claude-sonnet-4-5", "/tmp/zkcode-act-tests")
            .await
            .expect("session");
        let session_id = session.id;
        db.with_conn_blocking(|conn| {
            for idx in 0..3_i64 {
                conn.execute(
                    "INSERT INTO activities (id, session_id, operation_type, summary, \
                     status, timestamp, file_count, tool_result_json, created_at, updated_at) \
                     VALUES (?1, ?2, 'edit', 'did a thing', 'completed', ?3, 2, \
                     '{\"ok\":true}', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
                    rusqlite::params![format!("act-{idx}"), session_id, idx * 1000],
                )?;
            }
            Ok(())
        })
        .expect("seed");
        (db, session_id)
    }

    #[tokio::test]
    async fn count_and_paged_shape_match_legacy_queryforlist() {
        let (db, session_id) = seeded().await;

        assert_eq!(
            db.count_activities_by_session(&session_id)
                .await
                .expect("count"),
            3
        );
        assert_eq!(
            db.count_activities_by_session("missing")
                .await
                .expect("count"),
            0
        );

        // timestamp DESC：act-2（ts=2000）在最前。
        let page = db
            .find_activities_by_session_paged(&session_id, 0, 2)
            .await
            .expect("paged");
        assert_eq!(page.len(), 2);
        let first = page[0].as_object().expect("object");
        assert_eq!(first["id"], "act-2");
        assert_eq!(first["session_id"], session_id.as_str());
        assert_eq!(first["operation_type"], "edit");
        assert_eq!(first["file_count"], 2);
        // JSON 列作转义字符串透传（非嵌套对象）。
        assert_eq!(first["tool_result_json"], "{\"ok\":true}");
        // NULL 列（duration / decision / changed_files_json / insight_json）被剥离。
        assert!(!first.contains_key("duration"));
        assert!(!first.contains_key("decision"));
        assert!(!first.contains_key("changed_files_json"));

        // OFFSET 生效：跳过 2 条只剩 1 条（act-0）。
        let tail = db
            .find_activities_by_session_paged(&session_id, 2, 2)
            .await
            .expect("paged tail");
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].as_object().expect("object")["id"], "act-0");
    }
}
