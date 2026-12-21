//! Fail-closed eligibility and atomic attempt creation for restart recovery.
//!
//! Startup reconciliation always interrupts the previous process' active Runs
//! first. This module may then create a new queued attempt only when every
//! persisted fact needed to prove a read-only replay is still true.

#![allow(clippy::missing_errors_doc, clippy::too_many_lines, missing_docs)]

use std::fmt::Write as _;

use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::time::{format_rfc3339_micros, now_millis};
use crate::{Db, DbError};

const STARTUP_EPOCH_KEY: &str = "runtime.startupEpoch";

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecoveryEligibility {
    pub eligible: bool,
    pub code: String,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SafeRecoveryCandidate {
    pub task_id: String,
    pub previous_run_id: String,
    pub transcript_session_id: String,
    pub parent_task_id: Option<String>,
    pub parent_run_id: Option<String>,
    pub attempt: i64,
    pub task_version: i64,
    pub model: String,
    pub prompt: String,
    pub working_dir: String,
    pub execution_config: Value,
    pub execution_config_sha256: String,
    pub permission_fingerprint: String,
    pub workspace_binding_sha256: String,
    pub checkpoint_id: String,
    pub checkpoint: Value,
    pub eligibility: RecoveryEligibility,
}

#[derive(Clone, Debug)]
pub struct CreateSafeRecoveryAttempt {
    pub task_id: String,
    pub previous_run_id: String,
    checkpoint_digest: String,
    pub expected_task_version: i64,
    pub startup_epoch: i64,
    pub execution_config_sha256: String,
    pub permission_fingerprint: String,
    pub workspace_binding_sha256: String,
}

impl SafeRecoveryCandidate {
    fn checkpoint_digest(&self) -> String {
        sha256_hex(
            json!([self.checkpoint_id, self.checkpoint])
                .to_string()
                .as_bytes(),
        )
    }
}

impl CreateSafeRecoveryAttempt {
    /// Bind the writer to exactly the checked context, including result order.
    #[must_use]
    pub fn new(candidate: &SafeRecoveryCandidate, startup_epoch: i64) -> Self {
        Self {
            task_id: candidate.task_id.clone(),
            previous_run_id: candidate.previous_run_id.clone(),
            checkpoint_digest: candidate.checkpoint_digest(),
            expected_task_version: candidate.task_version,
            startup_epoch,
            execution_config_sha256: candidate.execution_config_sha256.clone(),
            permission_fingerprint: candidate.permission_fingerprint.clone(),
            workspace_binding_sha256: candidate.workspace_binding_sha256.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SafeRecoveryAttempt {
    pub task_id: String,
    pub run_id: String,
    pub transcript_session_id: String,
    pub parent_task_id: Option<String>,
    pub parent_run_id: Option<String>,
    pub attempt: i64,
    pub startup_epoch: i64,
    pub model: String,
    pub prompt: String,
    pub working_dir: String,
    pub execution_config: Value,
    pub checkpoint: Value,
}

#[derive(Debug)]
struct RecoveryOwner {
    task_id: String,
    parent_task_id: Option<String>,
    task_status: String,
    task_cleanup_status: String,
    task_type: String,
    execution_config_json: String,
    prompt: Option<String>,
    task_version: i64,
    task_usage_complete: bool,
    token_limit: Option<i64>,
    cost_limit: Option<i64>,
    deadline_at_ms: Option<i64>,
    consumed_tokens: i64,
    consumed_cost: i64,
    root_usage_complete: bool,
    run_id: String,
    attempt: i64,
    run_startup_epoch: i64,
    run_status: String,
    exit_reason: Option<String>,
    run_cleanup_status: String,
    run_usage_complete: bool,
    run_tokens: i64,
    run_cost: i64,
    transcript_session_id: String,
    model: String,
    parent_run_id: Option<String>,
    prompt_hash: Option<String>,
    checkpoint_id: Option<String>,
    working_dir: String,
    lifecycle: String,
    stop_reason: Option<String>,
    latest_checkpoint_id: Option<String>,
}

/// An inspection from another process cannot authorize this process's writes.
fn require_current_epoch(conn: &Connection, epoch: i64) -> Result<(), DbError> {
    let current: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM config WHERE key=?1 AND value=?2)",
        params![STARTUP_EPOCH_KEY, epoch.to_string()],
        |row| row.get(0),
    )?;
    if !current {
        return Err(DbError::Invalid("STARTUP_EPOCH_MISMATCH".into()));
    }
    Ok(())
}

impl Db {
    /// Persist and return the monotonically increasing process-start epoch.
    /// The data-directory OS lease makes this a single-owner sequence, while
    /// the transaction keeps it durable across a crash before reconciliation.
    pub async fn begin_runtime_startup_epoch(&self) -> Result<i64, DbError> {
        self.with_writer(|connection| {
            let tx = connection.transaction()?;
            let previous = tx
                .query_row(
                    "SELECT value FROM config WHERE key=?1",
                    params![STARTUP_EPOCH_KEY],
                    |row| row.get::<_, String>(0),
                )
                .optional()?
                .map_or(Ok(0_i64), |value| {
                    value.parse::<i64>().map_err(|_| {
                        DbError::Invalid("STARTUP_EPOCH_CORRUPT".to_owned())
                    })
                })?;
            let next = previous
                .checked_add(1)
                .ok_or_else(|| DbError::Invalid("STARTUP_EPOCH_EXHAUSTED".to_owned()))?;
            let now = format_rfc3339_micros(now_millis());
            tx.execute(
                "INSERT INTO config(key,value,updated_at) VALUES(?1,?2,?3)
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at",
                params![STARTUP_EPOCH_KEY, next.to_string(), now],
            )?;
            tx.commit()?;
            Ok(next)
        })
        .await
    }

    /// Inspect quarantined tasks with an owned Run at the current epoch. The
    /// result includes rejected candidates so operators can see the exact
    /// fail-closed reason without changing durable state.
    pub async fn inspect_safe_recovery_candidates(
        &self,
        startup_epoch: i64,
    ) -> Result<Vec<SafeRecoveryCandidate>, DbError> {
        if startup_epoch <= 0 {
            return Err(DbError::Invalid("STARTUP_EPOCH_INVALID".to_owned()));
        }
        self.with_reader(move |connection| {
            let tx = connection.transaction()?;
            require_current_epoch(&tx, startup_epoch)?;
            let task_ids = {
                let mut statement = tx.prepare(
                    "SELECT t.id FROM tasks t
                     JOIN run_envelopes r ON r.id=t.current_run_id AND r.task_id=t.id
                     WHERE t.status='needsAttention' ORDER BY t.created_at,t.id",
                )?;
                statement
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?
            };
            let candidates = task_ids
                .iter()
                .map(|task_id| assess_candidate(&tx, task_id, startup_epoch).map(|(c, _)| c))
                .collect::<Result<Vec<_>, _>>()?;
            tx.commit()?;
            Ok(candidates)
        })
        .await
    }

    /// Re-check eligibility and atomically create `attempt + 1`, copy the
    /// restorable checkpoint onto the new Run, carry prior-attempt usage into
    /// the Task budget, and make it current. Root reports claim execution
    /// and consume pending child results in this same transaction. A child
    /// remains queued and cannot run under an interrupted parent.
    pub async fn create_safe_recovery_attempt(
        &self,
        request: &CreateSafeRecoveryAttempt,
    ) -> Result<SafeRecoveryAttempt, DbError> {
        if request.startup_epoch <= 0 {
            return Err(DbError::Invalid("STARTUP_EPOCH_INVALID".to_owned()));
        }
        let request = request.clone();
        self.with_writer(move |connection| {
            let tx = connection.transaction()?;
            require_current_epoch(&tx, request.startup_epoch)?;
            let (candidate, receipts) = assess_candidate(&tx, &request.task_id, request.startup_epoch)?;
            if !candidate.eligibility.eligible {
                return Err(DbError::Invalid(format!(
                    "SAFE_RECOVERY_INELIGIBLE:{}",
                    candidate.eligibility.code
                )));
            }
            if candidate.checkpoint_digest() != request.checkpoint_digest
                || candidate.previous_run_id != request.previous_run_id
                || candidate.task_version != request.expected_task_version
                || candidate.execution_config_sha256 != request.execution_config_sha256
                || candidate.permission_fingerprint != request.permission_fingerprint
                || candidate.workspace_binding_sha256 != request.workspace_binding_sha256
            {
                return Err(DbError::Invalid("SAFE_RECOVERY_PROOF_CHANGED".to_owned()));
            }

            let now_ms = now_millis();
            let now = format_rfc3339_micros(now_ms);
            let new_run_id = uuid::Uuid::new_v4().to_string();
            let new_checkpoint_id = uuid::Uuid::new_v4().to_string();
            let next_attempt = candidate
                .attempt
                .checked_add(1)
                .ok_or_else(|| DbError::Invalid("RUN_ATTEMPT_EXHAUSTED".to_owned()))?;

            let owner = load_owner(&tx, &candidate.task_id)?;
            let carried_tokens = owner.consumed_tokens.saturating_add(owner.run_tokens);
            let carried_cost = owner.consumed_cost.saturating_add(owner.run_cost);
            if owner
                .token_limit
                .is_some_and(|limit| carried_tokens >= limit)
            {
                return Err(DbError::Invalid(
                    "SAFE_RECOVERY_TOKEN_BUDGET_EXHAUSTED".to_owned(),
                ));
            }
            if owner.cost_limit.is_some_and(|limit| carried_cost >= limit) {
                return Err(DbError::Invalid(
                    "SAFE_RECOVERY_COST_BUDGET_EXHAUSTED".to_owned(),
                ));
            }

            let mut checkpoint = candidate.checkpoint;
            if !receipts.is_empty() {
                checkpoint["familyTakeover"] = json!(true);
            }
            if let Some(object) = checkpoint.as_object_mut() {
                object.insert(
                    "reason".to_owned(),
                    Value::String("contextRecovered".to_owned()),
                );
                object.insert("terminalReason".to_owned(), Value::Null);
                if let Some(proof) = object
                    .get_mut("recoveryProof")
                    .and_then(Value::as_object_mut)
                {
                    proof.insert("runId".to_owned(), Value::String(new_run_id.clone()));
                    proof.insert("startupEpoch".to_owned(), json!(request.startup_epoch));
                    proof.insert(
                        "progress".to_owned(),
                        crate::checkpoint::recovery_progress(&tx, &new_run_id, false)?,
                    );
                    proof.insert(
                        "recoveredFromRunId".to_owned(),
                        Value::String(candidate.previous_run_id.clone()),
                    );
                    proof.insert(
                        "budget".to_owned(),
                        json!({
                            "tokenLimit": owner.token_limit,
                            "costLimitNanosUsd": owner.cost_limit,
                            "deadlineAtMs": owner.deadline_at_ms,
                            "consumedTokens": carried_tokens,
                            "consumedCostNanosUsd": carried_cost,
                            "usageComplete": true,
                        }),
                    );
                }
            }
            let checkpoint_json = serde_json::to_string(&checkpoint)?;

            tx.execute(
                "INSERT INTO run_envelopes
                    (id,session_id,task_id,attempt,startup_epoch,checkpoint_id,parent_run_id,
                     status,version,agent_type,model,prompt_hash,started_at,
                     verification_status,cleanup_status,total_tokens,total_cost_usd,
                     input_tokens,output_tokens,cache_read_tokens,cache_create_tokens,
                     cost_nanos_usd,usage_complete,tool_call_count,turn_count,created_at,updated_at)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,'queued',0,CASE WHEN ?7 IS NULL THEN 'query' ELSE 'subagent' END,?8,?9,?10,
                        'notRequested','notRequired',0,0.0,0,0,0,0,0,1,0,0,?10,?10)",
                params![
                    new_run_id,
                    candidate.transcript_session_id,
                    candidate.task_id,
                    next_attempt,
                    request.startup_epoch,
                    new_checkpoint_id,
                    candidate.parent_run_id,
                    candidate.model,
                    owner.prompt_hash,
                    now,
                ],
            )?;
            tx.execute(
                "INSERT INTO agent_checkpoints
                    (id,run_id,session_id,agent_id,seq,messages_json,file_state_json,
                     tool_call_count,turn_count,tokens_consumed,working_dir,created_at)
                 SELECT ?1,?2,session_id,agent_id,0,?3,file_state_json,
                        tool_call_count,turn_count,tokens_consumed,working_dir,?4
                 FROM agent_checkpoints WHERE id=?5 AND run_id=?6",
                params![
                    new_checkpoint_id,
                    new_run_id,
                    checkpoint_json,
                    now,
                    candidate.checkpoint_id,
                    candidate.previous_run_id,
                ],
            )?;
            if candidate.parent_task_id.is_none() {
                tx.execute(
                    "INSERT INTO run_workbench_bindings(root_run_id,request_message_id,created_at,updated_at)
                     SELECT ?1,request_message_id,?2,?2 FROM run_workbench_bindings WHERE root_run_id=?3",
                    params![new_run_id,now,candidate.previous_run_id],
                )?;
                tx.execute(
                    "INSERT INTO run_acceptance_criteria(criterion_id,root_run_id,ordinal,criterion_type,
                         source_text,status,created_at,updated_at)
                     SELECT lower(hex(randomblob(16))),?1,ordinal,criterion_type,source_text,'not_verified',?2,?2
                     FROM run_acceptance_criteria WHERE root_run_id=?3",
                    params![new_run_id,now,candidate.previous_run_id],
                )?;
            }
            if !receipts.is_empty() {
                crate::family_receipts::consume(&tx,&candidate.task_id,&new_run_id,&receipts)?;
                checkpoint["recoveryProof"]["progress"] =
                    crate::checkpoint::recovery_progress(&tx,&new_run_id,false)?;
                tx.execute(
                    "UPDATE agent_checkpoints SET messages_json=?1 WHERE id=?2 AND run_id=?3",
                    params![serde_json::to_string(&checkpoint)?,new_checkpoint_id,new_run_id],
                )?;
            }
            let task_updated = tx.execute(
                "UPDATE tasks SET current_run_id=?1,status='queued',reason='safeRecoveryQueued',
                    cleanup_status='notRequired',verification_status='notRequested',
                    budget_consumed_tokens=?2,budget_consumed_cost_nanos_usd=?3,
                    budget_version=budget_version+1,updated_at=?4,version=version+1
                 WHERE id=?5 AND current_run_id=?6 AND version=?7 AND status='needsAttention'",
                params![
                    new_run_id,
                    carried_tokens,
                    carried_cost,
                    now,
                    candidate.task_id,
                    candidate.previous_run_id,
                    request.expected_task_version,
                ],
            )?;
            if task_updated != 1 {
                return Err(DbError::Invalid(
                    "SAFE_RECOVERY_TASK_VERSION_CONFLICT".to_owned(),
                ));
            }
            crate::run::append_event_in_current_write(
                &tx,
                &new_run_id,
                "safe_recovery_queued",
                None,
                &json!({
                    "protocolVersion": 4,
                    "taskId": candidate.task_id,
                    "runId": new_run_id,
                    "previousRunId": candidate.previous_run_id,
                    "attempt": next_attempt,
                    "startupEpoch": request.startup_epoch,
                    "checkpointId": new_checkpoint_id,
                }),
            )?;
            if candidate.parent_task_id.is_none() && crate::task_runtime::claim_queued_run(
                &tx,&candidate.task_id,&new_run_id,request.expected_task_version+1
            )? != crate::CasOutcome::Applied {
                return Err(DbError::Invalid("REPORT_CLAIM_FAILED".into()));
            }
            tx.commit()?;
            Ok(SafeRecoveryAttempt {
                task_id: candidate.task_id,
                run_id: new_run_id,
                transcript_session_id: candidate.transcript_session_id,
                parent_task_id: candidate.parent_task_id,
                parent_run_id: candidate.parent_run_id,
                attempt: next_attempt,
                startup_epoch: request.startup_epoch,
                model: candidate.model,
                prompt: candidate.prompt,
                working_dir: candidate.working_dir,
                execution_config: candidate.execution_config,
                checkpoint,
            })
        })
        .await
    }
}

fn load_owner(connection: &Connection, task_id: &str) -> Result<RecoveryOwner, DbError> {
    connection
        .query_row(
            "SELECT task.id,task.parent_task_id,task.status,task.cleanup_status,task.task_type,
                    task.execution_config_json,task.prompt,task.version,task.usage_complete,
                    task.token_budget_limit,task.cost_budget_nanos_usd,task.deadline_at_ms,
                    task.budget_consumed_tokens,task.budget_consumed_cost_nanos_usd,
                    root.usage_complete,
                    run.id,run.attempt,run.startup_epoch,run.status,run.exit_reason,
                    run.cleanup_status,run.usage_complete,run.total_tokens,run.cost_nanos_usd,
                    run.session_id,run.model,run.parent_run_id,run.prompt_hash,run.checkpoint_id,
                    session.working_dir,task.lifecycle_policy,
                    COALESCE(NULLIF(run.requested_exit_reason,'serviceRestart'),
                             NULLIF(run.abort_reason,'serviceRestart')),
                    (SELECT id FROM agent_checkpoints WHERE run_id=run.id ORDER BY seq DESC LIMIT 1)
             FROM tasks task
             JOIN tasks root ON root.id=task.root_task_id
             JOIN run_envelopes run ON run.id=task.current_run_id AND run.task_id=task.id
             JOIN sessions session ON session.id=run.session_id
             WHERE task.id=?1",
            params![task_id],
            |row| {
                Ok(RecoveryOwner {
                    task_id: row.get(0)?,
                    parent_task_id: row.get(1)?,
                    task_status: row.get(2)?,
                    task_cleanup_status: row.get(3)?,
                    task_type: row.get(4)?,
                    execution_config_json: row.get(5)?,
                    prompt: row.get(6)?,
                    task_version: row.get(7)?,
                    task_usage_complete: row.get::<_, i64>(8)? != 0,
                    token_limit: row.get(9)?,
                    cost_limit: row.get(10)?,
                    deadline_at_ms: row.get(11)?,
                    consumed_tokens: row.get(12)?,
                    consumed_cost: row.get(13)?,
                    root_usage_complete: row.get::<_, i64>(14)? != 0,
                    run_id: row.get(15)?,
                    attempt: row.get(16)?,
                    run_startup_epoch: row.get(17)?,
                    run_status: row.get(18)?,
                    exit_reason: row.get(19)?,
                    run_cleanup_status: row.get(20)?,
                    run_usage_complete: row.get::<_, i64>(21)? != 0,
                    run_tokens: row.get(22)?,
                    run_cost: row.get(23)?,
                    transcript_session_id: row.get(24)?,
                    model: row.get(25)?,
                    parent_run_id: row.get(26)?,
                    prompt_hash: row.get(27)?,
                    checkpoint_id: row.get(28)?,
                    working_dir: row.get(29)?,
                    lifecycle: row.get(30)?,
                    stop_reason: row.get(31)?,
                    latest_checkpoint_id: row.get(32)?,
                })
            },
        )
        .optional()?
        .ok_or_else(|| DbError::Invalid("SAFE_RECOVERY_TASK_NOT_FOUND".to_owned()))
}

fn assess_candidate(
    connection: &Connection,
    task_id: &str,
    startup_epoch: i64,
) -> Result<(SafeRecoveryCandidate, Vec<crate::family_receipts::Receipt>), DbError> {
    let owner = load_owner(connection, task_id)?;
    if crate::content::session_retention(connection, &owner.transcript_session_id)?
        == crate::content::ContentRetention::Ephemeral
    {
        return Ok((
            SafeRecoveryCandidate {
                task_id: owner.task_id,
                previous_run_id: owner.run_id,
                transcript_session_id: owner.transcript_session_id,
                parent_task_id: owner.parent_task_id,
                parent_run_id: owner.parent_run_id,
                attempt: owner.attempt,
                task_version: owner.task_version,
                model: owner.model,
                working_dir: owner.working_dir,
                prompt: String::new(),
                execution_config: Value::Null,
                execution_config_sha256: String::new(),
                permission_fingerprint: String::new(),
                workspace_binding_sha256: String::new(),
                checkpoint_id: String::new(),
                checkpoint: Value::Null,
                eligibility: rejected(
                    "EPHEMERAL_RECOVERY_UNSUPPORTED",
                    "ephemeral executions cannot recover conversation content after restart",
                ),
            },
            Vec::new(),
        ));
    }
    // A broken task must not prevent inspection of unrelated conversations.
    let execution_config =
        serde_json::from_str(&owner.execution_config_json).unwrap_or(Value::Null);
    let execution_config_sha256 = sha256_hex(owner.execution_config_json.as_bytes());
    let permission_policy = json!({
        "version": execution_config.get("permissionPolicyVersion"),
        "isolation": execution_config.get("isolation"),
        "allowWriteTools": execution_config.get("allowWriteTools"),
        "allowedTools": execution_config.get("allowedTools"),
    });
    let permission_fingerprint = sha256_hex(&serde_json::to_vec(&permission_policy)?);
    let workspace_binding_sha256 = sha256_hex(owner.working_dir.as_bytes());
    let checkpoint_id = owner.checkpoint_id.clone().unwrap_or_default();
    let prompt = owner.prompt.clone().unwrap_or_default();
    let mut candidate = SafeRecoveryCandidate {
        task_id: owner.task_id.clone(),
        previous_run_id: owner.run_id.clone(),
        transcript_session_id: owner.transcript_session_id.clone(),
        parent_task_id: owner.parent_task_id.clone(),
        parent_run_id: owner.parent_run_id.clone(),
        attempt: owner.attempt,
        task_version: owner.task_version,
        model: owner.model.clone(),
        prompt,
        working_dir: owner.working_dir.clone(),
        execution_config,
        execution_config_sha256: execution_config_sha256.clone(),
        permission_fingerprint: permission_fingerprint.clone(),
        workspace_binding_sha256: workspace_binding_sha256.clone(),
        checkpoint_id,
        checkpoint: Value::Null,
        eligibility: eligible(),
    };

    macro_rules! reject {
        ($code:literal, $reason:literal) => {{
            candidate.eligibility = rejected($code, $reason);
            return Ok((candidate, Vec::new()));
        }};
    }

    if owner.task_status != "needsAttention" {
        reject!(
            "TASK_NOT_QUARANTINED",
            "task is not awaiting restart review"
        );
    }
    if crate::tool_ceiling::ToolCeiling::from_config(&candidate.execution_config).is_err() {
        reject!(
            "EXECUTION_CONFIG_INVALID",
            "saved execution policy is unreadable"
        );
    }
    if owner.task_type != "agent" || owner.lifecycle != "attached" {
        reject!(
            "RECOVERY_KIND_UNSUPPORTED",
            "only attached Agent tasks can be considered for recovery"
        );
    }
    if owner.run_status != "interrupted" || owner.exit_reason.as_deref() != Some("serviceRestart") {
        reject!(
            "RUN_NOT_SERVICE_INTERRUPTED",
            "current run was not factually interrupted by service restart"
        );
    }
    if owner.stop_reason.is_some() {
        reject!(
            "RUN_STOP_REQUESTED",
            "a stop or cancellation request predates the restart"
        );
    }
    if owner.run_startup_epoch >= startup_epoch {
        reject!(
            "RUN_EPOCH_NOT_OLDER",
            "run belongs to the current or a future startup epoch"
        );
    }
    if !matches!(
        owner.task_cleanup_status.as_str(),
        "notRequired" | "confirmed"
    ) || !matches!(
        owner.run_cleanup_status.as_str(),
        "notRequired" | "confirmed"
    ) {
        reject!(
            "CLEANUP_NOT_CONFIRMED",
            "task or run cleanup is pending or unconfirmed"
        );
    }
    if !owner.task_usage_complete || !owner.root_usage_complete || !owner.run_usage_complete {
        reject!(
            "USAGE_INCOMPLETE",
            "task, root budget, or interrupted run has incomplete usage"
        );
    }
    if owner
        .deadline_at_ms
        .is_none_or(|deadline| deadline <= now_millis())
    {
        reject!(
            "DEADLINE_EXPIRED",
            "the persisted finite task deadline is absent or expired"
        );
    }
    let carried_tokens = owner.consumed_tokens.saturating_add(owner.run_tokens);
    let carried_cost = owner.consumed_cost.saturating_add(owner.run_cost);
    if owner
        .token_limit
        .is_none_or(|limit| carried_tokens >= limit)
        || owner.cost_limit.is_none_or(|limit| carried_cost >= limit)
    {
        reject!(
            "BUDGET_EXHAUSTED",
            "no provable finite token or cost budget remains"
        );
    }

    if owner.parent_task_id.is_none() {
        if owner.run_startup_epoch <= 0
            || owner.run_startup_epoch.checked_add(1) != Some(startup_epoch)
            || owner.attempt != 1
        {
            reject!(
                "RECOVERY_KIND_UNSUPPORTED",
                "only the first restart can resume a report"
            );
        }
    } else if let Some(reason) = child_rejection(connection, &candidate)? {
        candidate.eligibility = reason;
        return Ok((candidate, Vec::new()));
    }

    // An earlier attempt may still own a late tool row. A new attempt must
    // never hide unfinished work, side effects or unsettled physical usage.
    let (unclean, unsafe_tools, unknown_usage, pending_interactions): (bool, bool, bool, bool) =
        connection.query_row(
            "WITH attempts AS (SELECT id FROM run_envelopes WHERE task_id=?1)
             SELECT
                EXISTS(SELECT 1 FROM tool_invocations WHERE run_id IN attempts AND
                    (status IN ('preparing','queued','running') OR cleanup_status IN ('pending','unconfirmed')))
                OR EXISTS(SELECT 1 FROM execution_resources WHERE run_id IN attempts AND status<>'released')
                OR EXISTS(SELECT 1 FROM tool_result_postprocessing WHERE task_id=?1 AND status='pending'),
                EXISTS(SELECT 1 FROM tool_invocations WHERE run_id IN attempts AND side_effect_class IN ('write','unknown')),
                EXISTS(SELECT 1 FROM llm_calls WHERE run_id IN attempts AND (status='started' OR usage_complete=0)),
                EXISTS(SELECT 1 FROM interaction_requests WHERE run_id IN attempts AND status='pending')",
            [&owner.task_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
    if unclean {
        reject!(
            "ACTIVE_OR_UNCLEAN_RESOURCE",
            "a tool, its result processing, or an execution resource is unresolved"
        );
    }
    if unsafe_tools {
        reject!(
            "SIDE_EFFECT_UNKNOWN",
            "write or unknown tool side effects forbid automatic replay"
        );
    }
    if unknown_usage {
        reject!(
            "LLM_USAGE_UNKNOWN",
            "a physical model request is unfinished or lacks authoritative usage"
        );
    }
    if pending_interactions {
        reject!(
            "INTERACTION_PENDING",
            "a user or permission interaction is still unresolved"
        );
    }
    let pending_inbox: i64 = connection.query_row(
        "SELECT COUNT(*) FROM task_inbox_messages
         WHERE task_id=?1 AND status IN ('queued','delivered')",
        params![owner.task_id],
        |row| row.get(0),
    )?;
    if pending_inbox != 0 {
        reject!(
            "INBOX_PENDING",
            "a collaboration message has not reached a safe consumption boundary"
        );
    }
    let child_dependencies: i64 = connection.query_row(
        "SELECT COUNT(*) FROM task_dependencies WHERE parent_task_id=?1",
        params![owner.task_id],
        |row| row.get(0),
    )?;
    if child_dependencies != 0 && owner.parent_task_id.is_some() {
        reject!(
            "DEPENDENCIES_UNSUPPORTED",
            "recursive or dependency-owning tasks are not automatically replayed"
        );
    }
    let existing_results: i64 = connection.query_row(
        "SELECT COUNT(*) FROM task_results WHERE task_id=?1",
        params![owner.task_id],
        |row| row.get(0),
    )?;
    if existing_results != 0 {
        reject!(
            "RESULT_ALREADY_COMMITTED",
            "an immutable result already exists for this task"
        );
    }

    if owner.checkpoint_id.is_none() || owner.latest_checkpoint_id.is_none() {
        reject!(
            "CHECKPOINT_MISSING",
            "the interrupted run has no current typed checkpoint"
        );
    }
    if owner.checkpoint_id != owner.latest_checkpoint_id {
        reject!(
            "CHECKPOINT_POINTER_STALE",
            "the run does not point to its latest checkpoint"
        );
    }
    // Do not load a foreign transcript, even for rejected candidates.
    let saved: Option<String> = connection
        .query_row(
            "SELECT messages_json FROM agent_checkpoints
          WHERE id=?1 AND run_id=?2 AND session_id=?3 AND agent_id=?4 AND working_dir=?5",
            params![
                owner.checkpoint_id,
                owner.run_id,
                owner.transcript_session_id,
                owner.task_id,
                owner.working_dir
            ],
            |row| row.get(0),
        )
        .optional()?;
    let Some(saved) = saved else {
        reject!(
            "CHECKPOINT_OWNER_MISMATCH",
            "checkpoint task, run, session, agent, or workspace binding differs"
        );
    };
    let Ok(checkpoint) = serde_json::from_str::<Value>(&saved) else {
        reject!("CHECKPOINT_NOT_RESTORABLE", "checkpoint is not valid JSON");
    };
    if checkpoint["schemaVersion"].as_u64() != Some(1)
        || checkpoint["kind"] != "contextCheckpoint"
        || checkpoint["reason"] == "terminal"
        || !checkpoint["terminalReason"].is_null()
        || checkpoint["restorable"] != true
        || checkpoint["truncated"] != false
        || checkpoint["model"] != owner.model
        || !checkpoint["messages"]
            .as_array()
            .is_some_and(|messages| crate::checkpoint_messages_are_replayable(messages))
    {
        reject!(
            "CHECKPOINT_NOT_RESTORABLE",
            "checkpoint is terminal, untyped, truncated, or otherwise incomplete"
        );
    }
    let Some(proof) = checkpoint["recoveryProof"].as_object() else {
        reject!(
            "RECOVERY_PROOF_MISSING",
            "checkpoint predates the fail-closed recovery proof contract"
        );
    };
    if proof.get("proofVersion").and_then(Value::as_u64) != Some(1)
        || proof.get("supported").and_then(Value::as_bool) != Some(true)
        || proof.get("startupEpoch").and_then(Value::as_i64) != Some(owner.run_startup_epoch)
        || proof.get("taskId").and_then(Value::as_str) != Some(owner.task_id.as_str())
        || proof.get("runId").and_then(Value::as_str) != Some(owner.run_id.as_str())
        || proof.get("sessionId").and_then(Value::as_str)
            != Some(owner.transcript_session_id.as_str())
        || proof.get("executionConfigSha256").and_then(Value::as_str)
            != Some(execution_config_sha256.as_str())
        || proof.get("permissionFingerprint").and_then(Value::as_str)
            != Some(permission_fingerprint.as_str())
        || proof.get("workspaceBindingSha256").and_then(Value::as_str)
            != Some(workspace_binding_sha256.as_str())
    {
        reject!(
            "RECOVERY_PROOF_MISMATCH",
            "checkpoint execution, permission, or workspace proof no longer matches"
        );
    }
    let proof_budget = proof.get("budget").cloned().unwrap_or(Value::Null);
    let mut expected_budget = json!({
        "tokenLimit": owner.token_limit,
        "costLimitNanosUsd": owner.cost_limit,
        "deadlineAtMs": owner.deadline_at_ms,
        "consumedTokens": owner.consumed_tokens,
        "consumedCostNanosUsd": owner.consumed_cost,
        "usageComplete": owner.task_usage_complete,
    });
    let family = owner.parent_task_id.is_none() && checkpoint["reason"] == "familyReady";
    if family
        && !crate::family_recovery::reconcile_budget(
            connection,
            &owner.task_id,
            &checkpoint["recoveryProof"]["family"],
            &mut expected_budget,
        )?
    {
        reject!(
            "FAMILY_LEDGER_MISMATCH",
            "child membership or settled charges do not reconcile"
        );
    }
    if proof_budget != expected_budget {
        reject!(
            "BUDGET_PROOF_MISMATCH",
            "checkpoint budget snapshot differs from the durable task account"
        );
    }
    if proof.get("progress")
        != Some(&crate::checkpoint::recovery_progress(
            connection,
            &owner.run_id,
            family,
        )?)
    {
        reject!(
            "CHECKPOINT_PROGRESS_STALE",
            "durable execution progressed beyond the saved context"
        );
    }
    candidate.checkpoint = checkpoint;
    if owner.parent_task_id.is_none()
        && !crate::report_recovery::current_report(connection, &candidate)?
    {
        reject!(
            "REPORT_NOT_CURRENT",
            "only the latest, fully settled read-only report is eligible"
        );
    }
    let receipts = if family {
        let Some(plan) = crate::family_recovery::prepare(connection, &mut candidate)? else {
            reject!(
                "FAMILY_NOT_SETTLED",
                "child ownership, results, inputs or cleanup are unconfirmed"
            );
        };
        plan
    } else {
        Vec::new()
    };
    Ok((candidate, receipts))
}

/// A quarantined parent still owns the dependency. This check does not make
/// it runnable, change its current attempt, or allow a dispatcher to claim it.
fn child_rejection(
    connection: &Connection,
    candidate: &SafeRecoveryCandidate,
) -> Result<Option<RecoveryEligibility>, DbError> {
    let sql = format!(
        "SELECT EXISTS(SELECT 1 {}
         JOIN task_dependencies edge ON edge.child_task_id=child.id AND edge.parent_task_id=parent.id
         WHERE child.id=?1 AND transcript.kind='internal' AND attempt.agent_type='subagent'
           AND parent.id=root.id AND parent.current_run_id=creator.id
           AND parent.status='needsAttention' AND creator.status='interrupted'
           AND creator.exit_reason='serviceRestart'
           AND COALESCE(creator.requested_exit_reason,'serviceRestart')='serviceRestart'
           AND COALESCE(creator.abort_reason,'serviceRestart')='serviceRestart'
           AND creator.usage_complete=1 AND creator.startup_epoch<=attempt.startup_epoch
           AND edge.lifecycle_policy='attached' AND edge.required=1
           AND edge.consumed_result_version IS NULL)",
        crate::task_dependencies::OWNED_ATTEMPTS
    );
    let owned: bool = connection.query_row(&sql, [&candidate.task_id], |row| row.get(0))?;
    if !owned {
        return Ok(Some(rejected(
            "PARENT_OWNERSHIP_MISMATCH",
            "the original interrupted parent no longer owns this attached attempt",
        )));
    }
    let granted: bool = connection.query_row(
        "SELECT EXISTS(
          SELECT 1 FROM task_budget_reservations grant_row
          JOIN tasks child ON child.id=grant_row.child_task_id
          JOIN tasks root ON root.id=child.root_task_id AND root.id=grant_row.root_task_id
          JOIN run_envelopes run ON run.id=root.current_run_id
          WHERE child.id=?1 AND grant_row.status='active' AND grant_row.settled_at IS NULL
            AND grant_row.reserved_tokens=child.token_budget_limit
            AND grant_row.reserved_cost_nanos_usd=child.cost_budget_nanos_usd
            AND child.deadline_at_ms<=root.deadline_at_ms
            AND root.budget_reserved_tokens>=grant_row.reserved_tokens
            AND root.budget_reserved_cost_nanos_usd>=grant_row.reserved_cost_nanos_usd
            AND (root.token_budget_limit IS NULL OR root.budget_consumed_tokens+
                 root.budget_reserved_tokens+run.total_tokens<=root.token_budget_limit)
            AND (root.cost_budget_nanos_usd IS NULL OR root.budget_consumed_cost_nanos_usd+
                 root.budget_reserved_cost_nanos_usd+run.cost_nanos_usd<=root.cost_budget_nanos_usd)
        )",
        [&candidate.task_id],
        |row| row.get(0),
    )?;
    if !granted {
        return Ok(Some(rejected(
            "BUDGET_RESERVATION_NOT_ACTIVE",
            "the original root budget no longer covers this child allocation",
        )));
    }
    Ok(None)
}

fn eligible() -> RecoveryEligibility {
    RecoveryEligibility {
        eligible: true,
        code: "ELIGIBLE".to_owned(),
        reason: "all durable recovery proofs match".to_owned(),
    }
}

pub(crate) fn rejected(code: &str, reason: &str) -> RecoveryEligibility {
    RecoveryEligibility {
        eligible: false,
        code: code.to_owned(),
        reason: reason.to_owned(),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut output = String::with_capacity(64);
    for byte in digest {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CasOutcome, CreateTaskWithRun, TaskBudgetLimits, new_agent_checkpoint};

    struct Fixture {
        db: Db,
        child_task_id: String,
        child_run_id: String,
    }

    async fn fixture() -> Fixture {
        seed(Db::open_in_memory().unwrap(), "attached").await
    }

    async fn seed(db: Db, lifecycle: &str) -> Fixture {
        let working_dir = "/tmp/zk-safe-recovery";
        let session = db
            .create_session("model", working_dir)
            .await
            .expect("session");
        let root_run_id = uuid::Uuid::new_v4().to_string();
        db.start_root_run_with_budget(
            &root_run_id,
            &session.id,
            Some(crate::run::AGENT_TYPE_QUERY),
            "model",
            &TaskBudgetLimits {
                token_limit: Some(10_000),
                cost_limit_nanos_usd: Some(10_000_000),
                deadline_at_ms: Some(now_millis() + 3_600_000),
            },
        )
        .await
        .expect("root");
        let child_task_id = uuid::Uuid::new_v4().to_string();
        let child_run_id = uuid::Uuid::new_v4().to_string();
        let child_session_id = uuid::Uuid::new_v4().to_string();
        let created = db
            .create_task_with_run(&CreateTaskWithRun {
                task_id: child_task_id.clone(),
                run_id: child_run_id.clone(),
                root_session_id: session.id.clone(),
                transcript_session_id: child_session_id.clone(),
                parent_task_id: Some(root_run_id.clone()),
                parent_run_id: Some(root_run_id),
                creator_tool_use_id: Some(uuid::Uuid::new_v4().to_string()),
                ordinal: 0,
                description: "recoverable child".to_owned(),
                prompt: Some("continue the read-only investigation".to_owned()),
                task_type: "agent".to_owned(),
                model: "model".to_owned(),
                working_dir: working_dir.to_owned(),
                execution_config_json: json!({
                    "isolation": "readOnly",
                    "lifecycle": lifecycle,
                    "allowWriteTools": false,
                    "allowedTools": ["Read", "Grep"],
                    "permissionPolicyVersion": 1,
                })
                .to_string(),
                startup_epoch: 0,
            })
            .await
            .expect("child");
        assert_eq!(
            db.claim_task_run_cas(&child_task_id, &child_run_id, created.task.version)
                .await
                .expect("claim"),
            CasOutcome::Applied
        );
        let mut checkpoint = new_agent_checkpoint(
            &child_run_id,
            &child_session_id,
            &child_task_id,
            0,
            json!({
                "schemaVersion": 1,
                "kind": "contextCheckpoint",
                "reason": "turnCadence",
                "restorable": true,
                "truncated": false,
                "model": "model",
                "systemPrompt": "You are a read-only child.",
                "messages": [{
                    "role": "user",
                    "content": "read only",
                    "thinking": null,
                    "toolCalls": [],
                    "toolCallId": null,
                    "images": [],
                }],
            }),
        );
        checkpoint.working_dir = Some(working_dir.to_owned());
        db.save_agent_checkpoint(&checkpoint)
            .await
            .expect("checkpoint");
        Fixture {
            db,
            child_task_id,
            child_run_id,
        }
    }

    fn request(candidate: &SafeRecoveryCandidate, startup_epoch: i64) -> CreateSafeRecoveryAttempt {
        CreateSafeRecoveryAttempt::new(candidate, startup_epoch)
    }

    async fn child_candidate(fixture: &Fixture, epoch: i64) -> SafeRecoveryCandidate {
        fixture
            .db
            .inspect_safe_recovery_candidates(epoch)
            .await
            .expect("inspect")
            .into_iter()
            .find(|candidate| candidate.task_id == fixture.child_task_id)
            .expect("child candidate")
    }

    async fn restart(fixture: &Fixture) -> i64 {
        let epoch = fixture.db.begin_runtime_startup_epoch().await.unwrap();
        fixture.db.reconcile_runtime_after_restart().await.unwrap();
        epoch
    }

    async fn assert_blocked(fixture: &Fixture, epoch: i64, reason: &str) {
        let candidate = child_candidate(fixture, epoch).await;
        assert_eq!(candidate.eligibility.code, reason);
        assert!(
            fixture
                .db
                .create_safe_recovery_attempt(&request(&candidate, epoch))
                .await
                .is_err()
        );
        let task = fixture
            .db
            .find_runtime_task_by_id(&fixture.child_task_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(task.current_run_id.as_ref(), Some(&fixture.child_run_id));
        assert_eq!(task.status.as_db(), "needsAttention");
    }

    #[tokio::test]
    async fn unreadable_configuration_rejects_only_its_owner() {
        let fixture = fixture().await;
        let db = &fixture.db;
        let other = db.create_session("model", "/tmp/other").await.unwrap();
        db.start_run("broken", &other.id, None, Some("query"), "model")
            .await
            .unwrap();
        let epoch = restart(&fixture).await;
        db.with_writer(|conn| {
            conn.execute(
                "UPDATE tasks SET execution_config_json='{' WHERE id='broken'",
                [],
            )?;
            Ok(())
        })
        .await
        .unwrap();
        let candidates = db.inspect_safe_recovery_candidates(epoch).await.unwrap();
        assert!(
            candidates
                .iter()
                .any(|c| c.task_id == fixture.child_task_id && c.eligibility.eligible)
        );
        assert!(
            candidates
                .iter()
                .any(|c| c.task_id == "broken" && c.eligibility.code == "EXECUTION_CONFIG_INVALID")
        );
    }

    #[tokio::test]
    async fn inspection_and_creation_require_the_actual_process_epoch() {
        let fixture = fixture().await;
        let old = restart(&fixture).await;
        let candidate = child_candidate(&fixture, old).await;
        let current = restart(&fixture).await;
        for stale in [old, current + 1] {
            assert!(
                fixture
                    .db
                    .inspect_safe_recovery_candidates(stale)
                    .await
                    .is_err()
            );
            assert!(
                fixture
                    .db
                    .create_safe_recovery_attempt(&request(&candidate, stale))
                    .await
                    .is_err()
            );
        }
        assert!(
            child_candidate(&fixture, current)
                .await
                .eligibility
                .eligible
        );
    }

    #[tokio::test]
    async fn only_current_attached_attempts_with_intact_grants_can_recover() {
        let detached = seed(Db::open_in_memory().unwrap(), "detached").await;
        assert_blocked(
            &detached,
            restart(&detached).await,
            "RECOVERY_KIND_UNSUPPORTED",
        )
        .await;
        for (sql, reason) in [
            (
                "UPDATE tasks SET current_run_id=NULL WHERE parent_task_id IS NULL",
                "PARENT_OWNERSHIP_MISMATCH",
            ),
            (
                "UPDATE tasks SET creator_run_id=NULL WHERE parent_task_id IS NOT NULL",
                "PARENT_OWNERSHIP_MISMATCH",
            ),
            (
                "UPDATE run_envelopes SET parent_run_id=NULL WHERE parent_run_id IS NOT NULL",
                "PARENT_OWNERSHIP_MISMATCH",
            ),
            ("DELETE FROM task_dependencies", "PARENT_OWNERSHIP_MISMATCH"),
            (
                "UPDATE run_envelopes SET requested_exit_reason='userCancelled' WHERE parent_run_id IS NULL",
                "PARENT_OWNERSHIP_MISMATCH",
            ),
            (
                "UPDATE run_envelopes SET total_tokens=2000 WHERE parent_run_id IS NOT NULL",
                "BUDGET_EXHAUSTED",
            ),
            (
                "UPDATE run_envelopes SET cost_nanos_usd=2000000 WHERE parent_run_id IS NOT NULL",
                "BUDGET_EXHAUSTED",
            ),
            (
                "UPDATE tasks SET deadline_at_ms=1 WHERE parent_task_id IS NOT NULL",
                "DEADLINE_EXPIRED",
            ),
            (
                "UPDATE agent_checkpoints SET session_id=(SELECT id FROM sessions WHERE kind='root')",
                "CHECKPOINT_OWNER_MISMATCH",
            ),
            (
                "UPDATE tasks SET token_budget_limit=2001 WHERE parent_task_id IS NOT NULL",
                "BUDGET_RESERVATION_NOT_ACTIVE",
            ),
            (
                "UPDATE tasks SET deadline_at_ms=1 WHERE parent_task_id IS NULL",
                "BUDGET_RESERVATION_NOT_ACTIVE",
            ),
            (
                "UPDATE agent_checkpoints SET messages_json=json_set(messages_json,'$.recoveryProof.startupEpoch',99)",
                "RECOVERY_PROOF_MISMATCH",
            ),
            (
                "UPDATE agent_checkpoints SET messages_json=json_set(messages_json,'$.schemaVersion',99)",
                "CHECKPOINT_NOT_RESTORABLE",
            ),
            (
                "UPDATE agent_checkpoints SET messages_json=json_set(messages_json,'$.reason','terminal')",
                "CHECKPOINT_NOT_RESTORABLE",
            ),
            (
                "UPDATE agent_checkpoints SET messages_json=json_set(messages_json,'$.terminalReason','cancelled')",
                "CHECKPOINT_NOT_RESTORABLE",
            ),
        ] {
            let fixture = fixture().await;
            let epoch = restart(&fixture).await;
            let candidate = child_candidate(&fixture, epoch).await;
            assert!(candidate.eligibility.eligible);
            fixture
                .db
                .with_writer(move |conn| {
                    assert_eq!(conn.execute(sql, [])?, 1);
                    Ok(())
                })
                .await
                .unwrap();
            assert!(
                fixture
                    .db
                    .create_safe_recovery_attempt(&request(&candidate, epoch))
                    .await
                    .is_err(),
                "{sql}"
            );
            assert_blocked(&fixture, epoch, reason).await;
        }
    }

    #[tokio::test]
    async fn cancellation_survives_both_abrupt_and_orderly_shutdown() {
        for orderly in [false, true] {
            let fixture = fixture().await;
            fixture.db.with_writer(|conn| {
                conn.execute("UPDATE run_envelopes SET status='cancelling',requested_exit_reason='userCancelled'
                              WHERE parent_run_id IS NOT NULL", [])?;
                conn.execute("UPDATE tasks SET status='cancelling' WHERE parent_task_id IS NOT NULL", [])?;
                Ok(())
            }).await.unwrap();
            if orderly {
                fixture.db.request_runtime_shutdown().await.unwrap();
            }
            let epoch = restart(&fixture).await;
            assert_blocked(&fixture, epoch, "RUN_STOP_REQUESTED").await;
        }
    }

    #[tokio::test]
    async fn inbox_input_cannot_disappear_between_checkpoint_and_crash() {
        use crate::task_runtime::InboxStatus::{Consumed, Delivered, Queued};
        for status in [Queued, Delivered, Consumed] {
            let fixture = fixture().await;
            let db = &fixture.db;
            let task = db
                .find_runtime_task_by_id(&fixture.child_task_id)
                .await
                .unwrap()
                .unwrap();
            let queued = db
                .enqueue_task_message(&task.session_id, &task.id, None, "new direction")
                .await
                .unwrap();
            let reason = if status == Consumed {
                let records = db
                    .consume_task_inbox_at_boundary(&task.id, &fixture.child_run_id)
                    .await
                    .unwrap();
                assert_eq!(records.len(), 1);
                "CHECKPOINT_PROGRESS_STALE"
            } else {
                if status == Delivered {
                    assert_eq!(
                        db.mark_task_inbox_message(&queued.message_id, Queued, Delivered, None)
                            .await
                            .unwrap(),
                        CasOutcome::Applied
                    );
                }
                "INBOX_PENDING"
            };
            assert_blocked(&fixture, restart(&fixture).await, reason).await;
            let records = db.read_task_inbox(&task.id, &[status], 10).await.unwrap();
            assert_eq!(records[0].message_id, queued.message_id);
        }
    }

    async fn finish_call_after_checkpoint(fixture: &Fixture) {
        let db = &fixture.db;
        let call = crate::NewLlmCall {
            call_id: uuid::Uuid::new_v4().to_string(),
            task_id: fixture.child_task_id.clone(),
            run_id: fixture.child_run_id.clone(),
            provider: "test".into(),
            model: "model".into(),
            route: None,
            provider_request_id: None,
        };
        db.start_llm_call_with_budget(
            &call,
            &crate::LlmCallBudgetReservation {
                input_tokens: 30,
                output_tokens: 3,
                cost_nanos_usd: 42,
            },
        )
        .await
        .unwrap();
        let checkpoint = db
            .latest_agent_checkpoint(&fixture.child_run_id)
            .await
            .unwrap()
            .unwrap();
        db.save_agent_checkpoint(&checkpoint).await.unwrap();
        db.finish_llm_call(
            &call.call_id,
            "completed",
            &crate::LlmUsageCompletion {
                input_tokens: Some(30),
                output_tokens: Some(3),
                cache_read_tokens: Some(0),
                cache_create_tokens: Some(0),
                cost_nanos_usd: Some(42),
                usage_complete: true,
                error_code: None,
            },
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_model_completion_after_the_checkpoint_requires_fresh_context() {
        let fixture = fixture().await;
        finish_call_after_checkpoint(&fixture).await;
        assert_blocked(
            &fixture,
            restart(&fixture).await,
            "CHECKPOINT_PROGRESS_STALE",
        )
        .await;
    }

    #[tokio::test]
    async fn a_late_save_cannot_rewind_or_replace_restart_evidence() {
        let fixture = fixture().await;
        let db = &fixture.db;
        let first = db
            .latest_agent_checkpoint(&fixture.child_run_id)
            .await
            .unwrap()
            .unwrap();
        let mut newer = first.clone();
        newer.id = uuid::Uuid::new_v4().to_string();
        newer.seq += 1;
        db.save_agent_checkpoint(&newer).await.unwrap();
        assert!(db.save_agent_checkpoint(&first).await.is_err());
        let epoch = restart(&fixture).await;
        assert!(db.save_agent_checkpoint(&newer).await.is_err());
        let candidate = child_candidate(&fixture, epoch).await;
        assert_eq!(candidate.checkpoint_id, newer.id);
        assert!(candidate.eligibility.eligible);
        db.with_writer(move |conn| {
            conn.execute(
                "UPDATE run_envelopes SET checkpoint_id=?1 WHERE id=?2",
                params![first.id, first.run_id],
            )?;
            Ok(())
        })
        .await
        .unwrap();
        assert_blocked(&fixture, epoch, "CHECKPOINT_POINTER_STALE").await;
    }

    #[tokio::test]
    async fn incomplete_agent_batch_cannot_create_a_recovery_attempt() {
        let fixture = fixture().await;
        let db = &fixture.db;
        let mut checkpoint = db
            .latest_agent_checkpoint(&fixture.child_run_id)
            .await
            .unwrap()
            .unwrap();
        checkpoint.messages["messages"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "role":"assistant", "content":"", "images":[],
                "toolCalls":[
                    {"id":"a", "name":"Agent", "arguments":"{}"},
                    {"id":"b", "name":"Agent", "arguments":"{}"}
                ]
            }));
        db.save_agent_checkpoint(&checkpoint).await.unwrap();
        let epoch = db.begin_runtime_startup_epoch().await.unwrap();
        db.reconcile_runtime_after_restart().await.unwrap();
        let candidate = child_candidate(&fixture, epoch).await;
        assert_eq!(candidate.eligibility.code, "CHECKPOINT_NOT_RESTORABLE");
        assert!(
            db.create_safe_recovery_attempt(&request(&candidate, epoch))
                .await
                .is_err()
        );
        let task = db
            .find_runtime_task_by_id(&fixture.child_task_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(task.current_run_id, Some(fixture.child_run_id));
    }

    #[tokio::test]
    async fn copied_checkpoint_turns_belong_to_the_previous_run() {
        let fixture = fixture().await;
        let db = &fixture.db;
        let mut checkpoint = db
            .latest_agent_checkpoint(&fixture.child_run_id)
            .await
            .unwrap()
            .unwrap();
        checkpoint.turn_count = 7;
        db.save_agent_checkpoint(&checkpoint).await.unwrap();
        let epoch = db.begin_runtime_startup_epoch().await.unwrap();
        db.reconcile_runtime_after_restart().await.unwrap();
        let candidate = child_candidate(&fixture, epoch).await;
        let attempt = db
            .create_safe_recovery_attempt(&request(&candidate, epoch))
            .await
            .unwrap();
        let mut resumed = db
            .latest_agent_checkpoint(&attempt.run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.turn_count, 7);
        resumed.id = uuid::Uuid::new_v4().to_string();
        resumed.seq += 1;
        resumed.turn_count += 1;
        db.save_agent_checkpoint(&resumed).await.unwrap();
        assert_eq!(
            db.find_run_by_id(&attempt.run_id)
                .await
                .unwrap()
                .unwrap()
                .turn_count,
            1
        );
        assert_eq!(
            db.find_run_by_id(&fixture.child_run_id)
                .await
                .unwrap()
                .unwrap()
                .turn_count,
            7
        );
    }

    #[tokio::test]
    async fn recovery_attempt_is_atomic_and_survives_another_pre_dispatch_crash() {
        let dir = std::env::temp_dir().join(format!("zk-safe-recovery-{}", uuid::Uuid::new_v4()));
        let path = dir.join("runtime.db");
        let mut fixture = seed(Db::open(&path).unwrap(), "attached").await;
        finish_call_after_checkpoint(&fixture).await;
        let mut latest = fixture
            .db
            .latest_agent_checkpoint(&fixture.child_run_id)
            .await
            .unwrap()
            .unwrap();
        latest.id = uuid::Uuid::new_v4().to_string();
        latest.seq += 1;
        latest.turn_count += 1;
        latest.tokens_consumed = 33;
        fixture.db.save_agent_checkpoint(&latest).await.unwrap();
        drop(fixture.db);
        fixture.db = Db::open(&path).unwrap();
        let first_epoch = restart(&fixture).await;
        let candidate = child_candidate(&fixture, first_epoch).await;
        assert!(
            candidate.eligibility.eligible,
            "{:?}",
            candidate.eligibility
        );
        let attempt = fixture
            .db
            .create_safe_recovery_attempt(&request(&candidate, first_epoch))
            .await
            .expect("attempt 2");
        assert_eq!(attempt.attempt, 2);
        assert_eq!(attempt.startup_epoch, first_epoch);
        assert_ne!(attempt.run_id, fixture.child_run_id);
        let current = fixture
            .db
            .find_runtime_task_by_id(&fixture.child_task_id)
            .await
            .expect("task")
            .expect("task exists");
        assert_eq!(current.status.as_db(), "queued");
        assert_eq!(
            current.current_run_id.as_deref(),
            Some(attempt.run_id.as_str())
        );

        // The interrupted creator still owns this dependency. A successful
        // copy must not silently give a dispatcher permission to execute.
        assert_eq!(
            fixture
                .db
                .claim_task_run_cas(&current.id, &attempt.run_id, current.version)
                .await
                .unwrap(),
            CasOutcome::InvalidTransition
        );
        // Crash before dispatch. Startup 2 interrupts the queued attempt
        // and then proves the copied checkpoint safe again.
        drop(fixture.db);
        fixture.db = Db::open(&path).unwrap();
        let second_epoch = restart(&fixture).await;
        assert_eq!(second_epoch, first_epoch + 1);
        let candidate = child_candidate(&fixture, second_epoch).await;
        assert!(
            candidate.eligibility.eligible,
            "{:?}",
            candidate.eligibility
        );
        assert_eq!(candidate.attempt, 2);
        let third = fixture
            .db
            .create_safe_recovery_attempt(&request(&candidate, second_epoch))
            .await
            .expect("attempt 3");
        assert_eq!(third.attempt, 3);
        assert_eq!(third.parent_run_id, attempt.parent_run_id);
        assert_eq!(third.transcript_session_id, attempt.transcript_session_id);
        let budget = &third.checkpoint["recoveryProof"]["budget"];
        assert_eq!(budget["consumedTokens"], 33);
        assert_eq!(budget["consumedCostNanosUsd"], 42);

        let attempts: i64 = fixture
            .db
            .with_reader({
                let task_id = fixture.child_task_id.clone();
                move |connection| {
                    connection
                        .query_row(
                            "SELECT COUNT(*) FROM run_envelopes WHERE task_id=?1",
                            params![task_id],
                            |row| row.get(0),
                        )
                        .map_err(Into::into)
                }
            })
            .await
            .expect("attempt count");
        assert_eq!(attempts, 3);
        drop(fixture);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn a_retry_must_not_hide_unresolved_work_from_an_earlier_attempt() {
        let fixture = fixture().await;
        let epoch = restart(&fixture).await;
        let candidate = child_candidate(&fixture, epoch).await;
        let attempt = fixture
            .db
            .create_safe_recovery_attempt(&request(&candidate, epoch))
            .await
            .unwrap();
        fixture
            .db
            .create_tool_invocation(&crate::NewToolInvocation {
                invocation_id: uuid::Uuid::new_v4().to_string(),
                task_id: fixture.child_task_id.clone(),
                run_id: fixture.child_run_id.clone(),
                tool_use_id: "late".into(),
                tool_name: "UnknownTool".into(),
                input_json: None,
                side_effect_class: "unknown".into(),
                directory_generation: None,
                connection_generation: None,
            })
            .await
            .unwrap();
        let retry = Fixture {
            child_run_id: attempt.run_id,
            ..fixture
        };
        assert_blocked(&retry, restart(&retry).await, "ACTIVE_OR_UNCLEAN_RESOURCE").await;
    }

    #[tokio::test]
    async fn write_boundaries_never_trigger_automatic_replay_or_rewrite_receipts() {
        use crate::{CleanupStatus, NewToolInvocation, ToolInvocationStatus};
        for (stage, reason) in [
            (ToolInvocationStatus::Preparing, "SIDE_EFFECT_UNKNOWN"),
            (ToolInvocationStatus::Running, "CLEANUP_NOT_CONFIRMED"),
            (ToolInvocationStatus::Succeeded, "SIDE_EFFECT_UNKNOWN"),
        ] {
            let f = fixture().await;
            let path = std::env::temp_dir().join(format!("zk-write-{}", uuid::Uuid::new_v4()));
            let invocation =
                f.db.create_tool_invocation(&NewToolInvocation {
                    invocation_id: uuid::Uuid::new_v4().to_string(),
                    task_id: f.child_task_id.clone(),
                    run_id: f.child_run_id.clone(),
                    tool_use_id: "write".into(),
                    tool_name: "Write".into(),
                    input_json: Some("{}".into()),
                    side_effect_class: "write".into(),
                    directory_generation: None,
                    connection_generation: None,
                })
                .await
                .unwrap();
            if stage != ToolInvocationStatus::Preparing {
                assert_eq!(
                    f.db.transition_tool_invocation_cas(
                        &invocation.invocation_id,
                        invocation.version,
                        ToolInvocationStatus::Running,
                        Some("{}"),
                        None,
                        None,
                        CleanupStatus::NotRequired,
                    )
                    .await
                    .unwrap(),
                    CasOutcome::Applied
                );
                std::fs::write(&path, "single effect").unwrap();
            }
            if stage == ToolInvocationStatus::Succeeded {
                assert_eq!(
                    f.db.transition_tool_invocation_cas(
                        &invocation.invocation_id,
                        invocation.version + 1,
                        ToolInvocationStatus::Succeeded,
                        Some("{}"),
                        Some("receipt"),
                        None,
                        CleanupStatus::Confirmed,
                    )
                    .await
                    .unwrap(),
                    CasOutcome::Applied
                );
            }
            let epoch = restart(&f).await;
            assert_blocked(&f, epoch, reason).await;
            let row: (i64, String, Option<String>) = f.db.with_conn_blocking(|db| {
                db.query_row("SELECT COUNT(*), status, output_ref FROM tool_invocations WHERE tool_name='Write'",
                    [], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).map_err(Into::into)
            }).unwrap();
            if stage == ToolInvocationStatus::Succeeded {
                assert_eq!(row, (1, "succeeded".into(), Some("receipt".into())));
            } else {
                assert_eq!(row, (1, "interrupted".into(), None));
            }
            if stage == ToolInvocationStatus::Preparing {
                assert!(!path.exists());
            } else {
                assert_eq!(std::fs::read_to_string(&path).unwrap(), "single effect");
                std::fs::remove_file(&path).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn unknown_side_effect_stays_needs_attention() {
        let fixture = fixture().await;
        fixture
            .db
            .with_writer({
                let task_id = fixture.child_task_id.clone();
                let run_id = fixture.child_run_id.clone();
                move |connection| {
                    let now = format_rfc3339_micros(now_millis());
                    connection.execute(
                        "INSERT INTO tool_invocations
                            (invocation_id,task_id,run_id,tool_use_id,tool_name,status,input_json,
                             side_effect_class,cleanup_status,version,terminal_at,created_at,updated_at)
                         VALUES(?1,?2,?3,?4,'UnknownTool','succeeded','{}','unknown',
                                'notRequired',0,?5,?5,?5)",
                        params![
                            uuid::Uuid::new_v4().to_string(),
                            task_id,
                            run_id,
                            uuid::Uuid::new_v4().to_string(),
                            now,
                        ],
                    )?;
                    Ok(())
                }
            })
            .await
            .expect("unsafe invocation");
        let epoch = fixture
            .db
            .begin_runtime_startup_epoch()
            .await
            .expect("epoch");
        fixture
            .db
            .reconcile_runtime_after_restart()
            .await
            .expect("reconcile");
        let candidate = child_candidate(&fixture, epoch).await;
        assert!(!candidate.eligibility.eligible);
        assert_eq!(candidate.eligibility.code, "SIDE_EFFECT_UNKNOWN");
        assert_eq!(
            fixture
                .db
                .find_runtime_task_by_id(&fixture.child_task_id)
                .await
                .expect("task")
                .expect("task exists")
                .status
                .as_db(),
            "needsAttention"
        );
    }

    #[tokio::test]
    async fn checkpoint_copy_failure_rolls_back_the_whole_attempt() {
        let fixture = fixture().await;
        let epoch = fixture
            .db
            .begin_runtime_startup_epoch()
            .await
            .expect("epoch");
        fixture
            .db
            .reconcile_runtime_after_restart()
            .await
            .expect("reconcile");
        let candidate = child_candidate(&fixture, epoch).await;
        assert!(candidate.eligibility.eligible);
        fixture
            .db
            .with_writer(|connection| {
                connection.execute_batch(
                    "CREATE TRIGGER fail_recovery_checkpoint
                     BEFORE INSERT ON agent_checkpoints
                     WHEN EXISTS(
                         SELECT 1 FROM run_envelopes run
                         WHERE run.id=NEW.run_id AND run.attempt>1
                     )
                     BEGIN
                       SELECT RAISE(ABORT,'injected recovery checkpoint failure');
                     END;",
                )?;
                Ok(())
            })
            .await
            .expect("failpoint");
        assert!(
            fixture
                .db
                .create_safe_recovery_attempt(&request(&candidate, epoch))
                .await
                .is_err()
        );
        let task = fixture
            .db
            .find_runtime_task_by_id(&fixture.child_task_id)
            .await
            .expect("task")
            .expect("task exists");
        assert_eq!(task.status.as_db(), "needsAttention");
        assert_eq!(
            task.current_run_id.as_deref(),
            Some(fixture.child_run_id.as_str())
        );
    }
}
