//! One read-only parent can finish its report once the *entire* launch batch
//! has durable results. Child execution and resource ownership never transfer.
use rusqlite::{Connection, params};
use serde_json::{Value, json};

use crate::{
    DbError, SafeRecoveryCandidate,
    family_receipts::{self, Receipt},
};

/// A child can settle before, during, or after the parent saves its wait.
/// Capture the exact membership of the original budget account at that cut.
pub(crate) fn capture(conn: &Connection, parent: &str) -> Result<Value, DbError> {
    let mut stmt = conn.prepare(
        "SELECT t.id,t.current_run_id,t.creator_tool_use_id,b.status
         FROM tasks t LEFT JOIN task_budget_reservations b
         ON b.child_task_id=t.id AND b.root_task_id=t.parent_task_id
         WHERE t.parent_task_id=?1 ORDER BY t.id",
    )?;
    let members = stmt
        .query_map([parent], |row| {
            Ok(json!({
                "task":row.get::<_,String>(0)?,
                "run":row.get::<_,Option<String>>(1)?,
                "call":row.get::<_,Option<String>>(2)?,
                "reservation":row.get::<_,Option<String>>(3)?
            }))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Value::Array(members))
}

/// Reconcile only *proven* child charges. Comparing the original budget
/// unchanged would reject a successful late settlement. Ignoring it would
/// allow unrelated spending or a second debit on takeover.
pub(crate) fn reconcile_budget(
    conn: &Connection,
    parent: &str,
    saved: &Value,
    expected: &mut Value,
) -> Result<bool, DbError> {
    let Some(members) = saved.as_array().filter(|rows| !rows.is_empty()) else {
        return Ok(false);
    };
    let mut stmt = conn.prepare(
        "SELECT t.id,t.current_run_id,t.creator_tool_use_id,b.used_tokens,b.used_cost_nanos_usd
         FROM tasks t JOIN task_budget_reservations b
           ON b.child_task_id=t.id AND b.root_task_id=t.parent_task_id
         JOIN run_envelopes r ON r.id=t.current_run_id AND r.task_id=t.id
         WHERE t.parent_task_id=?1 AND b.status='settled' AND b.usage_complete=1
           AND b.used_tokens=t.budget_consumed_tokens AND b.used_tokens=r.total_tokens
           AND b.used_cost_nanos_usd=t.budget_consumed_cost_nanos_usd AND b.used_cost_nanos_usd=r.cost_nanos_usd
         ORDER BY t.id"
    )?;
    let mut rows = stmt.query([parent])?;
    let (mut total, mut settled) = ([0_i64; 2], [0_i64; 2]);
    for member in members {
        let Some(row) = rows.next()? else {
            return Ok(false);
        };
        if member["task"] != row.get::<_, String>(0)?
            || member["run"] != row.get::<_, String>(1)?
            || member["call"] != row.get::<_, Option<String>>(2)?.as_deref().unwrap_or("")
            || !matches!(member["reservation"].as_str(), Some("active" | "settled"))
        {
            return Ok(false);
        }
        for i in 0..2 {
            let amount = row.get::<_, i64>(i + 3)?;
            let Some(sum) = total[i].checked_add(amount) else {
                return Ok(false);
            };
            total[i] = sum;
            if member["reservation"] == "settled" {
                settled[i] += amount;
            }
        }
    }
    if rows.next()?.is_some()
        || expected["consumedTokens"] != total[0]
        || expected["consumedCostNanosUsd"] != total[1]
    {
        return Ok(false);
    }
    expected["consumedTokens"] = json!(settled[0]);
    expected["consumedCostNanosUsd"] = json!(settled[1]);
    Ok(true)
}

fn safe_children(conn: &Connection, c: &SafeRecoveryCandidate) -> Result<bool, DbError> {
    let safe: bool = conn.query_row(
        "SELECT NOT EXISTS(
          SELECT 1 FROM tasks t JOIN run_envelopes r ON r.id=t.current_run_id
          JOIN run_envelopes parent ON parent.id=?2
          JOIN sessions s ON s.id=r.session_id
          WHERE t.parent_task_id=?1 AND (
            t.creator_run_id IS NOT parent.id OR r.attempt<>1 OR r.startup_epoch<>parent.startup_epoch
            OR r.model<>parent.model OR s.working_dir<>?3
            OR t.usage_complete<>1 OR r.usage_complete<>1
            OR t.cleanup_status NOT IN ('notRequired','confirmed')
            OR r.cleanup_status NOT IN ('notRequired','confirmed')
            OR r.requested_exit_reason IS NOT NULL OR r.abort_reason IS NOT NULL
            OR CASE WHEN json_valid(t.execution_config_json) THEN
                 json_extract(t.execution_config_json,'$.isolation') IS NOT 'readOnly'
                 OR json_type(t.execution_config_json,'$.allowWriteTools') IS NOT 'false'
                 OR json_extract(t.execution_config_json,'$.permissionPolicyVersion') IS NOT 1
                 OR json_extract(t.execution_config_json,'$.waitMode') IS NOT 'background'
               ELSE 1 END
            OR EXISTS(SELECT 1 FROM tasks nested WHERE nested.parent_task_id=t.id)
            OR EXISTS(SELECT 1 FROM task_inbox_messages i WHERE i.task_id=t.id AND i.status IN ('queued','delivered'))
            OR EXISTS(SELECT 1 FROM interaction_requests i WHERE i.run_id=r.id)
            OR EXISTS(SELECT 1 FROM execution_resources e WHERE e.run_id=r.id AND e.status<>'released')
            OR EXISTS(SELECT 1 FROM tool_result_postprocessing p WHERE p.task_id=t.id AND p.status='pending')
            OR EXISTS(SELECT 1 FROM tool_invocations i WHERE i.run_id=r.id AND (
                 i.task_id<>t.id OR i.status<>'succeeded' OR NOT (
                   (i.invocation_kind='tool' AND i.tool_name='Read' AND i.side_effect_class='read'
                     AND i.cleanup_status IN ('confirmed','notRequired'))
                   OR (i.invocation_kind='runtimeScope' AND i.tool_name='RunToolScope'
                     AND i.cleanup_status='confirmed'))))
            OR r.turn_count<=0 OR r.turn_count<>(SELECT COUNT(*) FROM llm_calls l WHERE l.run_id=r.id)
            OR EXISTS(SELECT 1 FROM llm_calls l WHERE l.run_id=r.id AND (
                 l.task_id<>t.id OR l.status<>'completed' OR l.model<>r.model OR l.usage_complete<>1
                 OR l.cost_nanos_usd IS NULL OR CASE WHEN json_valid(l.route) THEN
                    json_extract(l.route,'$.kind') IS NOT 'subAgent'
                    OR json_extract(l.route,'$.endpointSha256') IS NOT ?4
                    OR json_extract(l.route,'$.reason') IS NOT 'primary'
                    OR json_extract(l.route,'$.physicalAttempt') IS NOT 1
                 ELSE 1 END))
          ))
          AND NOT EXISTS(SELECT 1 FROM task_budget_reservations b WHERE b.root_task_id=?1
              AND (b.status<>'settled' OR NOT EXISTS(SELECT 1 FROM tasks t WHERE t.id=b.child_task_id AND t.parent_task_id=?1)))
          AND NOT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND (budget_reserved_tokens<>0 OR budget_reserved_cost_nanos_usd<>0))",
        params![c.task_id, c.previous_run_id, c.working_dir, c.checkpoint["reportBinding"]["endpoint"].as_str()],
        |row| row.get(0),
    )?;
    Ok(safe)
}

/// The wait checkpoint precedes receipt injection. Check its last assistant
/// batch against the actual transcript and the independent invocation log.
/// Tool completions can arrive in any order.
fn durable_batch(
    conn: &Connection,
    c: &SafeRecoveryCandidate,
    calls: &[Value],
    tail: &[Value],
    members: &[Value],
) -> Result<bool, DbError> {
    use crate::StoredBlock;
    let mut stmt = conn.prepare(
        "SELECT role, origin, content_json FROM messages
         WHERE session_id=?1 AND task_id=?2 AND run_id=?3 AND origin<>'task_result'
           AND seq_num >= (SELECT MAX(seq_num) FROM messages WHERE session_id=?1
              AND task_id=?2 AND run_id=?3 AND role='assistant')
         ORDER BY seq_num",
    )?;
    let mut rows = stmt.query(params![
        c.transcript_session_id,
        c.task_id,
        c.previous_run_id
    ])?;
    let mut declared = 0;
    let mut confirmed = std::collections::HashSet::new();
    while let Some(row) = rows.next()? {
        let Ok(blocks) = serde_json::from_str::<Vec<StoredBlock>>(&row.get::<_, String>(2)?) else {
            return Ok(false);
        };
        let role = row.get::<_, String>(0)?;
        let origin = row.get::<_, String>(1)?;
        if role == "assistant" && origin == "conversation" {
            for block in blocks {
                if let StoredBlock::ToolUse { id, name, input } = block {
                    let Some(call) = calls.get(declared) else {
                        return Ok(false);
                    };
                    if name != "Agent"
                        || call["id"] != id
                        || call["arguments"]
                            .as_str()
                            .and_then(|s| serde_json::from_str::<Value>(s).ok())
                            != Some(input)
                    {
                        return Ok(false);
                    }
                    declared += 1;
                }
            }
            continue;
        }
        let [
            StoredBlock::ToolResult {
                tool_use_id,
                content,
                is_error: false,
                metadata: Some(meta),
            },
        ] = blocks.as_slice()
        else {
            return Ok(false);
        };
        let Some(member) = members.iter().find(|member| member["call"] == *tool_use_id) else {
            return Ok(false);
        };
        let snapshot = &meta["structuredResult"];
        if role != "user"
            || origin != "tool_result"
            || !confirmed.insert(tool_use_id.clone())
            || snapshot["taskType"] != "agent"
            || snapshot["lifecycle"] != "attached"
            || snapshot["parentTaskId"] != c.task_id
            || snapshot["sessionId"] != c.transcript_session_id
            || snapshot["taskId"] != member["task"]
            || snapshot["runId"] != member["run"]
            || !tail.iter().any(|r| {
                r["toolCallId"] == *tool_use_id
                    && r["metadata"]["agentTaskId"] == member["task"]
                    && r["metadata"]["toolResultIsError"] == false
                    && r["content"] == *content
            })
        {
            return Ok(false);
        }
    }
    Ok(declared == members.len() && confirmed.len() == members.len())
}

/// Verify an exact bijection between durable launches, their adjacent tool
/// results and the attached tasks. Text in a tool output cannot create a link.
fn launch_batch_matches(conn: &Connection, c: &SafeRecoveryCandidate) -> Result<bool, DbError> {
    let Some(messages) = c.checkpoint["messages"].as_array() else {
        return Ok(false);
    };
    let Some(index) = messages.iter().rposition(|m| m["role"] == "assistant") else {
        return Ok(false);
    };
    let Some(calls) = messages[index]["toolCalls"].as_array() else {
        return Ok(false);
    };
    let tail = &messages[index + 1..];
    let members = &c.checkpoint["recoveryProof"]["family"];
    let Some(members) = members.as_array() else {
        return Ok(false);
    };
    if calls.len() != members.len() || tail.len() != members.len() {
        return Ok(false);
    }
    let mut matching = conn.prepare(
        "SELECT i.input_json FROM tool_invocations i WHERE i.task_id=?1 AND i.run_id=?2
          AND i.invocation_kind='tool' AND i.tool_name='Agent' AND i.tool_use_id=?3",
    )?;
    for member in members {
        let Some(id) = member["call"].as_str() else {
            return Ok(false);
        };
        let Some(call) = calls.iter().find(|x| x["name"] == "Agent" && x["id"] == id) else {
            return Ok(false);
        };
        let mut rows = matching.query(params![c.task_id, c.previous_run_id, id])?;
        let Some(row) = rows.next()? else {
            return Ok(false);
        };
        let Ok(recorded) = serde_json::from_str::<Value>(&row.get::<_, String>(0)?) else {
            return Ok(false);
        };
        if rows.next()?.is_some()
            || call["arguments"]
                .as_str()
                .and_then(|s| serde_json::from_str::<Value>(s).ok())
                != Some(recorded)
        {
            return Ok(false);
        }
    }
    durable_batch(conn, c, calls, tail, members)
}

pub(crate) fn prepare(
    conn: &Connection,
    c: &mut SafeRecoveryCandidate,
) -> Result<Option<Vec<Receipt>>, DbError> {
    if !safe_children(conn, c)? || !launch_batch_matches(conn, c)? {
        return Ok(None);
    }
    let Some(plan) = family_receipts::plan(conn, &c.task_id, &c.previous_run_id)? else {
        return Ok(None);
    };
    let Some(messages) = c.checkpoint["messages"].as_array_mut() else {
        return Ok(None);
    };
    messages.extend(plan.iter().map(|receipt| {
        json!({
            "role":"user","metadata":{"taskResult":true,"sourceTaskId":receipt.task_id},
            "content":receipt.text,"images":[],"toolCalls":[]
        })
    }));
    Ok(Some(plan))
}
