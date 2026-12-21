//! A single report from settled reads or a fully verified family of results.
use rusqlite::{Connection, params};
use serde_json::Value;

use crate::{DbError, SafeRecoveryCandidate, tool_ceiling::ToolCeiling};

pub(crate) fn is_report(config: &Value, checkpoint: &Value) -> bool {
    config["source"] == "conversation"
        && ["endpoint", "workspace"].iter().all(|&key| {
            checkpoint["reportBinding"][key]
                .as_str()
                .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        })
        && ToolCeiling::from_config(config).is_ok_and(|policy| {
            let Some(names) = policy.allowed.as_ref() else {
                return false;
            };
            match checkpoint["reason"].as_str() {
                Some("reportReady") => policy.allows("Read") && names.len() == 1,
                Some("familyReady") => {
                    policy.allows("Agent")
                        && names
                            .iter()
                            .all(|name| matches!(name.as_str(), "Agent" | "Read"))
                }
                _ => false,
            }
        })
}

/// The original task must still own the latest user request, with no later
/// conversation, dependents or work beyond the exact checkpoint.
pub(crate) fn current_report(
    conn: &Connection,
    candidate: &SafeRecoveryCandidate,
) -> Result<bool, DbError> {
    let checkpoint = &candidate.checkpoint;
    if !is_report(&candidate.execution_config, checkpoint)
        || candidate.previous_run_id != candidate.task_id
        || candidate.parent_run_id.is_some()
        || candidate.attempt != 1
    {
        return Ok(false);
    }
    let Some(user) = checkpoint["currentUserMessageId"].as_str() else {
        return Ok(false);
    };
    let Some(tail) = checkpoint["messages"]
        .as_array()
        .and_then(|rows| rows.last())
    else {
        return Ok(false);
    };
    if tail["role"] != "tool" || tail["metadata"]["toolResultIsError"] != false {
        return Ok(false);
    }
    let family = checkpoint["reason"] == "familyReady";
    let valid = conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM run_envelopes r
            JOIN tasks t ON t.id=r.task_id AND t.root_task_id=t.id AND t.session_id=r.session_id
            JOIN sessions s ON s.id=r.session_id AND s.kind='root'
            JOIN agent_checkpoints cp ON cp.id=r.checkpoint_id
            JOIN run_workbench_bindings b ON b.root_run_id=r.id AND b.result_message_id IS NULL
            JOIN messages m ON m.id=b.request_message_id AND m.run_id=r.id AND m.session_id=s.id
            WHERE r.id=?1 AND r.agent_type='query' AND m.id=?2 AND m.role='user'
              AND m.origin='conversation' AND m.task_id=t.id
              AND NOT EXISTS(SELECT 1 FROM run_envelopes newer WHERE newer.session_id=s.id
                    AND newer.rowid>r.rowid)
              AND NOT EXISTS(SELECT 1 FROM messages later WHERE later.session_id=s.id
                    AND later.seq_num>m.seq_num AND (later.run_id IS NOT r.id
                       OR (later.role='user' AND later.origin<>'tool_result'
                           AND NOT (?5 AND later.origin='task_result' AND later.task_id=t.id))))
              AND ?5 = EXISTS(SELECT 1 FROM tasks child WHERE child.parent_task_id=t.id)
              AND NOT EXISTS(SELECT 1 FROM interaction_requests i WHERE i.run_id=r.id)
              AND cp.tool_call_count>0 AND cp.turn_count>0
              AND cp.tool_call_count=(SELECT COUNT(*) FROM tool_invocations i WHERE i.run_id=r.id)
              AND NOT EXISTS(SELECT 1 FROM tool_invocations i WHERE i.run_id=r.id AND
                 (i.invocation_kind<>'tool' OR (i.tool_name<>'Read' AND NOT (?5 AND i.tool_name='Agent'))
                  OR i.side_effect_class<>'read'
                  OR i.status<>'succeeded' OR i.task_id<>t.id))
              AND EXISTS(SELECT 1 FROM tool_invocations i WHERE i.run_id=r.id AND i.tool_use_id=?3)
              AND cp.turn_count=(SELECT COUNT(*) FROM llm_calls c WHERE c.run_id=r.id)
              AND NOT EXISTS(SELECT 1 FROM llm_calls c WHERE c.run_id=r.id AND
                (c.status<>'completed' OR c.cost_nanos_usd IS NULL OR c.model<>r.model OR c.task_id<>t.id
                 OR c.conversation<>1 OR CASE WHEN json_valid(c.route) THEN
                    json_extract(c.route,'$.endpointSha256') IS NOT ?4
                    OR json_extract(c.route,'$.reason') IS NOT 'primary'
                    OR json_extract(c.route,'$.physicalAttempt') IS NOT 1
                 ELSE 1 END))
        )",
        params![
            candidate.previous_run_id,
            user,
            tail["toolCallId"].as_str(),
            checkpoint["reportBinding"]["endpoint"].as_str(),
            family
        ],
        |row| row.get(0),
    )?;
    Ok(valid)
}

impl crate::Db {
    /// Return only the new final answer and its previous message for live UI
    /// reconciliation. Never replace earlier conversation history on a miss.
    ///
    /// # Errors
    /// Returns storage errors while reading the committed message.
    pub async fn completed_report_messages(
        &self,
        run_id: &str,
    ) -> Result<Option<(String, crate::MessageRecord)>, DbError> {
        use rusqlite::OptionalExtension;
        let run_id = run_id.to_owned();
        let ids: Option<(String, String)> = self
            .with_reader(move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT p.id,m.id FROM task_results r
                 JOIN messages m ON m.id=r.final_message_id AND m.run_id=r.run_id
                 JOIN messages p ON p.session_id=m.session_id AND p.seq_num<m.seq_num
                 WHERE r.run_id=?1 AND r.status='complete' ORDER BY p.seq_num DESC LIMIT 1",
                        [run_id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?)
            })
            .await?;
        let Some((anchor, id)) = ids else {
            return Ok(None);
        };
        Ok(self
            .get_message_by_id(&id)
            .await?
            .map(|record| (anchor, record)))
    }
}
