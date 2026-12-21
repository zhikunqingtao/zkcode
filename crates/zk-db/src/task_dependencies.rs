//! Durable Task dependencies are projections of the original Run lineage.
//! Rebuilding one never delivers a message, starts an executor or wakes a parent.
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;

use crate::{Db, DbError, MessageRole, SessionDetail, StoredBlock};

/// Payload-free dependency in a root task tree, ordered by child creation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[allow(missing_docs)]
pub struct TaskDependencySnapshot {
    pub root_task_id: String,
    pub parent_task_id: String,
    /// The creating attempt, even if the parent has since changed attempts.
    pub parent_run_id: String,
    /// Current parent attempt proven to have taken over this consumed result.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_takeover_run_id: Option<String>,
    pub parent_status: String,
    pub parent_run_status: String,
    pub child_task_id: String,
    pub child_run_id: String,
    pub child_session_id: String,
    pub child_status: String,
    pub creator_tool_use_id: Option<String>,
    pub lifecycle_policy: String,
    pub required: bool,
    pub result_version: Option<i64>,
    pub result_status: Option<String>,
    pub consumed_result_version: Option<i64>,
    /// Unconsumed inputs bound to this child attempt. They never transfer to a retry.
    pub pending_inbox_count: i64,
}

// The child Task belongs to the root session. Its Run owns a separate internal
// transcript. Validate both paths before exposing an edge or reconstructing it.
pub(crate) const OWNED_ATTEMPTS: &str = "
    FROM tasks child
    JOIN tasks parent ON parent.id=child.parent_task_id
        AND parent.session_id=child.session_id AND parent.root_task_id=child.root_task_id
    JOIN tasks root ON root.id=child.root_task_id AND root.session_id=child.session_id
        AND root.parent_task_id IS NULL
    JOIN run_envelopes creator ON creator.id=child.creator_run_id AND creator.task_id=parent.id
    JOIN sessions source ON source.id=creator.session_id
        AND (source.id=parent.session_id OR
             (source.parent_session_id=parent.session_id AND source.parent_task_id=parent.id))
    JOIN run_envelopes attempt ON attempt.id=child.current_run_id
        AND attempt.task_id=child.id AND attempt.parent_run_id=creator.id
    JOIN sessions transcript ON transcript.id=attempt.session_id
        AND (transcript.id=child.session_id OR
             (transcript.parent_session_id=child.session_id AND transcript.parent_task_id=child.id))";

/// A copied sequence-zero checkpoint is durable evidence that one physical
/// attempt succeeded another. Ordinary later turns and event-log entries do
/// not grant ownership of the interrupted attempt's children.
pub(crate) const RECOVERY_SUCCESSORS: &str = "
    SELECT previous.id previous_id, successor.id next_id, successor.task_id,
           successor.session_id, successor.status, successor.attempt,
           CASE WHEN json_valid(cp.messages_json) THEN json_type(cp.messages_json,'$.familyTakeover')='true' END family
    FROM run_envelopes previous
    JOIN run_envelopes successor ON successor.task_id=previous.task_id
         AND successor.session_id=previous.session_id AND successor.attempt=previous.attempt+1
         AND successor.parent_run_id IS previous.parent_run_id AND successor.startup_epoch>previous.startup_epoch
    JOIN agent_checkpoints cp ON cp.run_id=successor.id AND cp.seq=0
         AND cp.session_id=successor.session_id AND cp.agent_id=successor.task_id
    WHERE previous.status='interrupted' AND previous.exit_reason='serviceRestart'
      AND CASE WHEN json_valid(cp.messages_json) THEN
          json_extract(cp.messages_json,'$.recoveryProof.recoveredFromRunId')=previous.id
          AND json_extract(cp.messages_json,'$.recoveryProof.runId')=successor.id
          AND json_extract(cp.messages_json,'$.recoveryProof.taskId')=successor.task_id
          AND json_extract(cp.messages_json,'$.recoveryProof.sessionId')=successor.session_id
          AND json_extract(cp.messages_json,'$.recoveryProof.startupEpoch')=successor.startup_epoch
      ELSE 0 END";

/// A durable result reference for one interrupted Agent call, without its body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InterruptedChildResult {
    /// The original assistant message containing the call.
    pub message_id: String,
    /// Provider call ID within the creating Run.
    pub tool_use_id: String,
    /// Child Task owning this immutable result.
    pub task_id: String,
    /// Version for an explicit `TaskOutput` read.
    pub result_version: i64,
    /// Stored result status, independent of the interrupted parent.
    pub result_status: String,
}

pub(crate) fn interrupted_child_results(
    conn: &Connection,
    detail: &SessionDetail,
) -> Result<Vec<InterruptedChildResult>, DbError> {
    let sql = format!(
        "SELECT message.seq_num,creator.id,invocation.tool_use_id,child.id,
                result.result_version,result.status
         {OWNED_ATTEMPTS}
         JOIN task_dependencies edge ON edge.child_task_id=child.id AND edge.parent_task_id=parent.id
         JOIN tool_invocations invocation ON invocation.run_id=creator.id AND invocation.task_id=parent.id
             AND invocation.tool_use_id=child.creator_tool_use_id
         JOIN task_results result ON result.task_id=child.id AND result.run_id=attempt.id
         JOIN messages message ON message.session_id=creator.session_id
             AND message.run_id=creator.id AND message.task_id=parent.id
         WHERE creator.session_id=?1 AND creator.status='interrupted'
           AND invocation.invocation_kind='tool' AND invocation.tool_name='Agent' AND invocation.status='interrupted'
           AND child.task_type='agent' AND child.lifecycle_policy='attached' AND edge.lifecycle_policy='attached'
           AND child.status IN ('succeeded','partial','failed','cancelled')
           AND attempt.status IN ('completed','failed','cancelled')
           AND (message.role='user' OR (message.role='assistant' AND message.origin='conversation'
                AND message.source_task_id IS NULL))
           AND edge.consumed_result_version IS NULL
           AND NOT EXISTS(SELECT 1 FROM task_result_receipts receipt
               WHERE receipt.consumer_task_id=parent.id AND receipt.producer_task_id=child.id
                 AND receipt.result_version=result.result_version)"
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([&detail.session_id])?;
    let mut calls = std::collections::BTreeMap::new();
    while let Some(row) = rows.next()? {
        // The session snapshot is already parsed and ordered by unique seq_num.
        let seq: i64 = row.get(0)?;
        let Ok(index) = detail.messages.binary_search_by_key(&seq, |m| m.seq_num) else {
            continue;
        };
        let message = &detail.messages[index];
        let tool_use_id: String = row.get(2)?;
        for block in &message.content {
            let agent = match (message.role, block) {
                (MessageRole::Assistant, StoredBlock::ToolUse { id, name, .. })
                    if id == &tool_use_id =>
                {
                    name == "Agent"
                }
                (
                    MessageRole::User,
                    StoredBlock::ToolResult {
                        tool_use_id: id, ..
                    },
                ) if id == &tool_use_id => false,
                _ => continue,
            };
            let reference = if agent {
                Some(InterruptedChildResult {
                    message_id: message.id.clone(),
                    tool_use_id: tool_use_id.clone(),
                    task_id: row.get(3)?,
                    result_version: row.get(4)?,
                    result_status: row.get(5)?,
                })
            } else {
                None
            };
            // A second occurrence in the same Run means either an existing
            // tool result or an ambiguous call ID. Never guess the owner.
            calls
                .entry((row.get::<_, String>(1)?, tool_use_id.clone()))
                .and_modify(|previous| *previous = None)
                .or_insert(reference);
        }
    }
    Ok(calls.into_values().flatten().collect())
}

/// Restore missing edges and reconcile their cached receipt versions. Existing
/// conflicting owners are never reassigned. A result alone is not consumption.
pub(crate) fn rebuild(conn: &Connection, now: &str) -> Result<usize, DbError> {
    let sql = format!(
        "INSERT INTO task_dependencies
             (parent_task_id,child_task_id,lifecycle_policy,required,
              consumed_result_version,created_at,updated_at)
         SELECT parent.id,child.id,child.lifecycle_policy,
             child.lifecycle_policy='attached' AND NOT (child.task_type='shell' AND
               CASE WHEN (SELECT content_retention FROM sessions WHERE id=child.session_id)='ephemeral'
                    THEN EXISTS(SELECT 1 FROM task_dependencies existing WHERE existing.child_task_id=child.id AND existing.required=0)
                    ELSE json_extract(child.execution_config_json,'$.temporaryService') IS 1
               END),
             (SELECT MAX(receipt.result_version)
                FROM task_result_receipts receipt
                JOIN task_results result ON result.task_id=receipt.producer_task_id
                    AND result.result_version=receipt.result_version AND result.run_id=attempt.id
                    AND result.content_sha256 IS receipt.result_sha256
                JOIN messages message ON message.id=receipt.message_id
                    AND message.task_id=parent.id AND message.session_id=creator.session_id
                    AND message.origin='task_result' AND message.source_task_id=child.id AND message.role='user'
               WHERE child.lifecycle_policy='attached'
                 AND (message.run_id=creator.id OR EXISTS(
                     SELECT 1 FROM ({RECOVERY_SUCCESSORS}) handoff WHERE handoff.family
                       AND handoff.previous_id=creator.id AND handoff.next_id=message.run_id))
                 AND receipt.consumer_task_id=parent.id AND receipt.producer_task_id=child.id),
             child.created_at,?1
         {OWNED_ATTEMPTS}
         WHERE child.parent_task_id IS NOT NULL
         ON CONFLICT(child_task_id) DO UPDATE SET
             required=excluded.required,consumed_result_version=excluded.consumed_result_version,
             updated_at=excluded.updated_at
         WHERE task_dependencies.parent_task_id=excluded.parent_task_id
           AND task_dependencies.lifecycle_policy=excluded.lifecycle_policy
           AND (task_dependencies.required<>excluded.required
                OR task_dependencies.consumed_result_version IS NOT excluded.consumed_result_version)"
    );
    Ok(conn.execute(&sql, [now])?)
}

/// Only the original parent attempt may ingest a current, attached child result.
pub(crate) fn waiting_parent_transcript(
    conn: &Connection,
    parent_task_id: &str,
    parent_run_id: &str,
    child_task_id: &str,
) -> Result<String, DbError> {
    let sql = format!(
        "SELECT creator.session_id
         {OWNED_ATTEMPTS}
         JOIN task_dependencies edge ON edge.child_task_id=child.id
             AND edge.parent_task_id=parent.id AND edge.lifecycle_policy=child.lifecycle_policy
         WHERE child.id=?1 AND child.lifecycle_policy='attached' AND parent.id=?2
           AND creator.id=?3 AND creator.id=parent.current_run_id
           AND edge.required=1 AND creator.status IN ('running','waitingDependencies')
           AND creator.status=parent.status AND creator.requested_exit_reason IS NULL"
    );
    conn.query_row(
        &sql,
        params![child_task_id, parent_task_id, parent_run_id],
        |row| row.get(0),
    )
    .optional()?
    .ok_or_else(|| DbError::Invalid("TASK_RESULT_NOT_OWNED".into()))
}

impl Db {
    /// Read dependency identities and delivery state without loading message bodies.
    ///
    /// # Errors
    /// Returns the underlying database error if the snapshot cannot be read.
    pub async fn task_dependencies_for_session(
        &self,
        root_session_id: &str,
    ) -> Result<Vec<TaskDependencySnapshot>, DbError> {
        let session_id = root_session_id.to_owned();
        self.with_reader(move |conn| load(conn, &session_id, None))
            .await
    }
}

pub(crate) fn load(
    conn: &Connection,
    root_session_id: &str,
    root_task_id: Option<&str>,
) -> Result<Vec<TaskDependencySnapshot>, DbError> {
    let sql = format!(
        "SELECT child.root_task_id,parent.id,creator.id,parent.status,creator.status,
                child.id,attempt.id,attempt.session_id,child.status,child.creator_tool_use_id,
                edge.lifecycle_policy,edge.required,result.result_version,result.status,
                edge.consumed_result_version,
                (SELECT COUNT(*) FROM task_inbox_messages inbox
                 WHERE inbox.task_id=child.id AND inbox.target_run_id=attempt.id
                   AND inbox.status IN ('queued','delivered')),
                CASE WHEN parent.current_run_id<>creator.id AND edge.lifecycle_policy='attached'
                          AND edge.consumed_result_version=result.result_version
                     THEN (SELECT h.next_id FROM ({RECOVERY_SUCCESSORS}) h
                           WHERE h.family AND h.previous_id=creator.id AND h.next_id=parent.current_run_id)
                END
         {OWNED_ATTEMPTS}
         JOIN task_dependencies edge ON edge.child_task_id=child.id
             AND edge.parent_task_id=parent.id AND edge.lifecycle_policy=child.lifecycle_policy
         LEFT JOIN task_results result ON result.task_id=child.id AND result.run_id=attempt.id
             AND result.result_version=(SELECT MAX(r.result_version) FROM task_results r
                 WHERE r.task_id=child.id AND r.run_id=attempt.id)
         WHERE child.session_id=?1 AND (?2 IS NULL OR child.root_task_id=?2)
         ORDER BY child.created_at,child.rowid"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params![root_session_id, root_task_id], |row| {
        Ok(TaskDependencySnapshot {
            root_task_id: row.get(0)?,
            parent_task_id: row.get(1)?,
            parent_run_id: row.get(2)?,
            parent_status: row.get(3)?,
            parent_run_status: row.get(4)?,
            child_task_id: row.get(5)?,
            child_run_id: row.get(6)?,
            child_session_id: row.get(7)?,
            child_status: row.get(8)?,
            creator_tool_use_id: row.get(9)?,
            lifecycle_policy: row.get(10)?,
            required: row.get(11)?,
            result_version: row.get(12)?,
            result_status: row.get(13)?,
            consumed_result_version: row.get(14)?,
            pending_inbox_count: row.get(15)?,
            parent_takeover_run_id: row.get(16)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}
