//! Durable child-agent checkpoints stored in the primary `SQLite` database.

use std::collections::HashSet;
use std::fmt::Write as _;

use rusqlite::OptionalExtension;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::time::{format_rfc3339_micros, now_millis};
use crate::{Db, DbError};

/// Validate the saved transcript before declaring or accepting an exact resume.
/// A call ID belongs only to the adjacent assistant batch. Recovery cannot
/// invent missing receipts, discard duplicates or borrow a later turn's result.
#[must_use]
pub fn checkpoint_messages_are_replayable(messages: &[Value]) -> bool {
    let mut pending = HashSet::new();
    for message in messages {
        let Some(calls) = message.get("toolCalls").and_then(Value::as_array) else {
            return false;
        };
        if !message.get("content").is_some_and(Value::is_string)
            || !message
                .get("images")
                .and_then(Value::as_array)
                .is_some_and(Vec::is_empty)
        {
            return false;
        }
        let role = message.get("role").and_then(Value::as_str);
        if role == Some("tool") {
            let Some(id) = message["toolCallId"].as_str() else {
                return false;
            };
            if !calls.is_empty() || !pending.remove(id) {
                return false;
            }
            continue;
        }
        if !pending.is_empty() || !message["toolCallId"].is_null() {
            return false;
        }
        match role {
            Some("system" | "user") if calls.is_empty() => {}
            Some("assistant") => {
                for call in calls {
                    let Some(id) = call["id"].as_str() else {
                        return false;
                    };
                    if id.trim().is_empty()
                        || !pending.insert(id)
                        || call["name"]
                            .as_str()
                            .is_none_or(|name| name.trim().is_empty())
                        || !call["arguments"].is_string()
                    {
                        return false;
                    }
                }
            }
            _ => return false,
        }
    }
    !messages.is_empty() && pending.is_empty()
}

/// Stored checkpoint projection.
#[derive(Clone, Debug, PartialEq)]
pub struct AgentCheckpointRecord {
    /// Checkpoint identifier.
    pub id: String,
    /// Durable child run identifier.
    pub run_id: String,
    /// Child session identifier.
    pub session_id: String,
    /// Runtime agent identifier.
    pub agent_id: String,
    /// Monotonic checkpoint sequence within the run.
    pub seq: i64,
    /// Serialized conversation state.
    pub messages: Value,
    /// Optional file-state projection.
    pub file_state: Option<Value>,
    /// Number of completed tool calls.
    pub tool_call_count: i64,
    /// Number of completed LLM turns.
    pub turn_count: i64,
    /// Tokens consumed through this checkpoint.
    pub tokens_consumed: i64,
    /// Authorized workspace at checkpoint time.
    pub working_dir: Option<String>,
    /// RFC 3339 creation timestamp.
    pub created_at: String,
}

fn enrich_recovery_proof(
    tx: &rusqlite::Transaction<'_>,
    checkpoint: &AgentCheckpointRecord,
    messages: &mut Value,
) -> Result<(), DbError> {
    // Recovery proofs contain content-derived hashes. Temporary checkpoints
    // are usable only within their live scope, never as restart evidence.
    let persistent = crate::content::session_retention(tx, &checkpoint.session_id)?
        == crate::content::ContentRetention::Persistent;
    if persistent
        && matches!(
            messages.get("kind").and_then(Value::as_str),
            Some("contextCheckpoint")
        )
    {
        let owner: Option<CheckpointRecoveryOwner> = tx
            .query_row(
                "SELECT run.task_id,run.startup_epoch,task.parent_task_id,
                                task.task_type,task.execution_config_json,
                                task.token_budget_limit,task.cost_budget_nanos_usd,
                                task.deadline_at_ms,task.budget_consumed_tokens,
                                task.budget_consumed_cost_nanos_usd,task.usage_complete,
                                session.working_dir
                         FROM run_envelopes run
                         JOIN tasks task ON task.id=run.task_id
                         JOIN sessions session ON session.id=run.session_id
                         WHERE run.id=?1 AND run.session_id=?2",
                rusqlite::params![checkpoint.run_id, checkpoint.session_id],
                |row| {
                    Ok(CheckpointRecoveryOwner {
                        task_id: row.get(0)?,
                        startup_epoch: row.get(1)?,
                        parent_task_id: row.get(2)?,
                        task_type: row.get(3)?,
                        execution_config_json: row.get(4)?,
                        token_budget_limit: row.get(5)?,
                        cost_budget_nanos_usd: row.get(6)?,
                        deadline_at_ms: row.get(7)?,
                        consumed_tokens: row.get(8)?,
                        consumed_cost_nanos_usd: row.get(9)?,
                        usage_complete: row.get::<_, i64>(10)? != 0,
                        working_dir: row.get(11)?,
                    })
                },
            )
            .optional()?;
        if let Some(owner) = owner {
            let mut proof = recovery_proof(checkpoint, &owner)?;
            let family = messages["reason"] == "familyReady" && owner.parent_task_id.is_none();
            if family {
                proof["family"] = crate::family_recovery::capture(tx, &owner.task_id)?;
            }
            proof["progress"] = recovery_progress(tx, &checkpoint.run_id, family)?;
            let object = messages
                .as_object_mut()
                .ok_or_else(|| DbError::Invalid("CONTEXT_CHECKPOINT_NOT_OBJECT".to_owned()))?;
            object.insert("recoveryProof".to_owned(), proof);
        }
    }
    Ok(())
}

/// Compare durable progress, not timestamps. A request can finish in the
/// checkpoint's millisecond or start before the save and finish afterwards.
/// Restart lifecycle events themselves do not advance these counters.
pub(crate) fn recovery_progress(
    conn: &rusqlite::Connection,
    run_id: &str,
    family: bool,
) -> Result<Value, DbError> {
    Ok(conn.query_row(
        "SELECT
           (SELECT COUNT(*) FROM llm_calls WHERE run_id=?1 AND status<>'started'),
           (SELECT COUNT(*) FROM tool_invocations WHERE run_id=?1 AND terminal_at IS NOT NULL),
           (SELECT MAX(seq_num) FROM messages WHERE run_id=?1 AND (?2=0 OR origin<>'task_result')),
           (SELECT COUNT(*) FROM interaction_requests WHERE run_id=?1 AND status<>'pending')",
        rusqlite::params![run_id, family],
        |row| {
            Ok(json!({
                "finishedCalls": row.get::<_,i64>(0)?,
                "finishedTools": row.get::<_,i64>(1)?,
                "lastMessageSeq": row.get::<_,Option<i64>>(2)?,
                "closedInteractions": row.get::<_,i64>(3)?,
            }))
        },
    )?)
}

impl Db {
    /// Insert or replace the unique `(run_id, seq)` checkpoint.
    ///
    /// # Errors
    /// Returns [`DbError`] when checkpoint JSON serialization or the `SQLite` write fails.
    pub async fn save_agent_checkpoint(
        &self,
        checkpoint: &AgentCheckpointRecord,
    ) -> Result<(), DbError> {
        let checkpoint = checkpoint.clone();
        self.with_writer(move |conn| {
            let tx = conn.transaction()?;
            let mut messages = checkpoint.messages.clone();
            enrich_recovery_proof(&tx, &checkpoint, &mut messages)?;
            let messages_json = crate::content::store_text(
                &tx,
                &checkpoint.session_id,
                &serde_json::to_string(&messages)?,
            )?;
            let file_state_json = checkpoint
                .file_state
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            let file_state_json = crate::content::store_optional(
                &tx,
                &checkpoint.session_id,
                file_state_json.as_deref(),
            )?;
            tx.execute(
                "INSERT INTO agent_checkpoints \
                 (id, run_id, session_id, agent_id, seq, messages_json, file_state_json, \
                  tool_call_count, turn_count, tokens_consumed, working_dir, created_at) \
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12) \
                 ON CONFLICT(run_id, seq) DO UPDATE SET \
                   id=excluded.id, session_id=excluded.session_id, agent_id=excluded.agent_id, \
                   messages_json=excluded.messages_json, file_state_json=excluded.file_state_json, \
                   tool_call_count=excluded.tool_call_count, turn_count=excluded.turn_count, \
                   tokens_consumed=excluded.tokens_consumed, working_dir=excluded.working_dir, \
                   created_at=excluded.created_at",
                rusqlite::params![
                    checkpoint.id,
                    checkpoint.run_id,
                    checkpoint.session_id,
                    checkpoint.agent_id,
                    checkpoint.seq,
                    messages_json,
                    file_state_json,
                    checkpoint.tool_call_count,
                    checkpoint.turn_count,
                    checkpoint.tokens_consumed,
                    checkpoint.working_dir,
                    checkpoint.created_at,
                ],
            )?;
            // Checkpoint counters follow the logical task. A recovered run
            // starts at the copied sequence-zero checkpoint and owns only the
            // turns after it. Never rewind the pointer, replace the copied
            // baseline, or rewrite a closed attempt's recovery evidence.
            let owned = tx.execute(
                "UPDATE run_envelopes SET checkpoint_id=?1, updated_at=?2,
                    turn_count=MAX(turn_count, ?5 - CASE WHEN attempt>1 THEN COALESCE(
                       (SELECT turn_count FROM agent_checkpoints WHERE run_id=?3 AND seq=0),0)
                       ELSE 0 END)
                 WHERE id=?3 AND session_id=?4 AND terminal_at IS NULL
                   AND EXISTS(SELECT 1 FROM tasks WHERE id=run_envelopes.task_id AND current_run_id=?3)
                   AND NOT EXISTS(SELECT 1 FROM agent_checkpoints WHERE run_id=?3 AND seq>?6)
                   AND (attempt=1 OR ?6>0)",
                rusqlite::params![
                    checkpoint.id,
                    checkpoint.created_at,
                    checkpoint.run_id,
                    checkpoint.session_id,
                    checkpoint.turn_count,
                    checkpoint.seq,
                ],
            )?;
            if owned != 1 {
                return Err(DbError::Invalid(
                    "CHECKPOINT_RUN_OWNERSHIP_MISMATCH".to_owned(),
                ));
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    /// Load the newest checkpoint for a run.
    ///
    /// # Errors
    /// Returns [`DbError`] when the `SQLite` query or checkpoint JSON decoding fails.
    pub async fn latest_agent_checkpoint(
        &self,
        run_id: &str,
    ) -> Result<Option<AgentCheckpointRecord>, DbError> {
        let run_id = run_id.to_owned();
        self.with_reader(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, run_id, session_id, agent_id, seq, messages_json, file_state_json, \
                 tool_call_count, turn_count, tokens_consumed, working_dir, created_at \
                 FROM agent_checkpoints WHERE run_id=?1 ORDER BY seq DESC LIMIT 1",
            )?;
            let mut rows = stmt.query([run_id])?;
            let Some(row) = rows.next()? else {
                return Ok(None);
            };
            let session_id: String = row.get(2)?;
            let messages_json = crate::content::load_row_text(conn, &session_id, row.get(5)?)?;
            let file_state_json = crate::content::load_optional(conn, &session_id, row.get(6)?)?;
            Ok(Some(AgentCheckpointRecord {
                id: row.get(0)?,
                run_id: row.get(1)?,
                session_id,
                agent_id: row.get(3)?,
                seq: row.get(4)?,
                messages: serde_json::from_str(&messages_json)?,
                file_state: file_state_json
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()?,
                tool_call_count: row.get(7)?,
                turn_count: row.get(8)?,
                tokens_consumed: row.get(9)?,
                working_dir: row.get(10)?,
                created_at: row.get(11)?,
            }))
        })
        .await
    }
}

#[derive(Debug)]
struct CheckpointRecoveryOwner {
    task_id: String,
    startup_epoch: i64,
    parent_task_id: Option<String>,
    task_type: String,
    execution_config_json: String,
    token_budget_limit: Option<i64>,
    cost_budget_nanos_usd: Option<i64>,
    deadline_at_ms: Option<i64>,
    consumed_tokens: i64,
    consumed_cost_nanos_usd: i64,
    usage_complete: bool,
    working_dir: String,
}

fn recovery_proof(
    checkpoint: &AgentCheckpointRecord,
    owner: &CheckpointRecoveryOwner,
) -> Result<Value, DbError> {
    let execution_config: Value = serde_json::from_str(&owner.execution_config_json)?;
    let allowed_tools = execution_config.get("allowedTools");
    let permission_policy = json!({
        "version": execution_config.get("permissionPolicyVersion"),
        "isolation": execution_config.get("isolation"),
        "allowWriteTools": execution_config.get("allowWriteTools"),
        "allowedTools": allowed_tools,
    });
    let permission_policy_json = serde_json::to_vec(&permission_policy)?;
    let supported = owner.task_type == "agent"
        && checkpoint.working_dir.as_deref() == Some(owner.working_dir.as_str())
        && if owner.parent_task_id.is_none() {
            crate::report_recovery::is_report(&execution_config, &checkpoint.messages)
        } else {
            execution_config
                .get("permissionPolicyVersion")
                .and_then(Value::as_u64)
                == Some(1)
                && execution_config.get("isolation").and_then(Value::as_str) == Some("readOnly")
                && execution_config
                    .get("allowWriteTools")
                    .and_then(Value::as_bool)
                    == Some(false)
                && allowed_tools.is_some_and(Value::is_array)
        };
    Ok(json!({
        "proofVersion": 1,
        "supported": supported,
        "taskId": owner.task_id,
        "runId": checkpoint.run_id,
        "sessionId": checkpoint.session_id,
        "startupEpoch": owner.startup_epoch,
        "executionConfigSha256": sha256_hex(owner.execution_config_json.as_bytes()),
        "permissionFingerprint": sha256_hex(&permission_policy_json),
        "workspaceBindingSha256": sha256_hex(owner.working_dir.as_bytes()),
        "budget": {
            "tokenLimit": owner.token_budget_limit,
            "costLimitNanosUsd": owner.cost_budget_nanos_usd,
            "deadlineAtMs": owner.deadline_at_ms,
            "consumedTokens": owner.consumed_tokens,
            "consumedCostNanosUsd": owner.consumed_cost_nanos_usd,
            "usageComplete": owner.usage_complete,
        },
    }))
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut output = String::with_capacity(64);
    for byte in digest {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

/// Build a checkpoint with a generated id and current timestamp.
#[must_use]
pub fn new_agent_checkpoint(
    run_id: &str,
    session_id: &str,
    agent_id: &str,
    seq: i64,
    messages: Value,
) -> AgentCheckpointRecord {
    AgentCheckpointRecord {
        id: uuid::Uuid::new_v4().to_string(),
        run_id: run_id.to_owned(),
        session_id: session_id.to_owned(),
        agent_id: agent_id.to_owned(),
        seq,
        messages,
        file_state: None,
        tool_call_count: 0,
        turn_count: 0,
        tokens_consumed: 0,
        working_dir: None,
        created_at: format_rfc3339_micros(now_millis()),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn latest_checkpoint_is_durable_and_idempotent_per_sequence() {
        let db = Db::open_in_memory().expect("db");
        let session = db
            .create_session("model", "/tmp/checkpoint")
            .await
            .expect("session");
        db.start_run("run-1", &session.id, None, Some("query"), "model")
            .await
            .expect("run");
        let mut first = new_agent_checkpoint("run-1", &session.id, "agent-1", 1, json!(["a"]));
        db.save_agent_checkpoint(&first).await.expect("save first");
        first.messages = json!(["replaced"]);
        db.save_agent_checkpoint(&first)
            .await
            .expect("replace first");
        let second = new_agent_checkpoint("run-1", &session.id, "agent-1", 2, json!(["b"]));
        db.save_agent_checkpoint(&second)
            .await
            .expect("save second");

        let loaded = db
            .latest_agent_checkpoint("run-1")
            .await
            .expect("load")
            .expect("checkpoint");
        assert_eq!(loaded.seq, 2);
        assert_eq!(loaded.messages, json!(["b"]));
        assert_eq!(
            db.find_run_by_id("run-1")
                .await
                .expect("run lookup")
                .expect("run exists")
                .checkpoint_id
                .as_deref(),
            Some(second.id.as_str())
        );
        assert!(
            db.latest_agent_checkpoint("missing")
                .await
                .expect("missing query")
                .is_none()
        );
    }
}
