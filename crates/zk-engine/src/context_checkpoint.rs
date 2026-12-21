//! Bounded, typed context checkpoints shared by root and child agent loops.
//!
//! Checkpoints are recovery evidence, not permission to resume. Inline image bytes
//! and likely credentials are deliberately excluded; the envelope records whether
//! it remains safe to reconstruct the request exactly.

use serde_json::{Value, json};
use zk_db::{Db, DbError};
use zk_llm::{ChatMessage, ChatRequest, Role, ToolCallRequest};

const CHECKPOINT_SCHEMA_VERSION: u32 = 1;
const MAX_CHECKPOINT_MESSAGES: usize = 64;
const MAX_MESSAGE_CHARS: usize = 32 * 1024;
const MAX_ARGUMENT_CHARS: usize = 16 * 1024;
const MAX_SYSTEM_CHARS: usize = 64 * 1024;

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct ReportBinding {
    pub endpoint: String,
    pub workspace: String,
}

/// Why a durable checkpoint was taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CheckpointReason<'a> {
    ReportReady(&'a ReportBinding),
    FamilyReady(&'a ReportBinding),
    RunStarted,
    SteeringApplied,
    ContextCompacted,
    ContextRecovered,
    ToolSubmitted,
    ParentWaiting,
    TurnCadence,
    ToolCadence,
    Terminal,
}

impl CheckpointReason<'_> {
    const fn as_str(self) -> &'static str {
        match self {
            Self::ReportReady(_) => "reportReady",
            Self::FamilyReady(_) => "familyReady",
            Self::RunStarted => "runStarted",
            Self::SteeringApplied => "steeringApplied",
            Self::ContextCompacted => "contextCompacted",
            Self::ContextRecovered => "contextRecovered",
            Self::ToolSubmitted => "toolSubmitted",
            Self::ParentWaiting => "parentWaiting",
            Self::TurnCadence => "turnCadence",
            Self::ToolCadence => "toolCadence",
            Self::Terminal => "terminal",
        }
    }
}

/// Per-run checkpoint cursor and counters.
pub(crate) struct ContextCheckpointState {
    pub(crate) report_binding: Option<ReportBinding>,
    run_id: String,
    session_id: String,
    agent_id: String,
    next_seq: i64,
    working_dir: Option<String>,
    personal_memory_section: Option<String>,
    pub(crate) turn_count: u32,
    pub(crate) tool_call_count: u32,
    pub(crate) tokens_consumed: i64,
}

impl ContextCheckpointState {
    /// Continue after the newest committed sequence. A read failure is surfaced so
    /// callers can fail closed rather than overwrite an unknown checkpoint.
    pub(crate) async fn load(
        db: &Db,
        run_id: &str,
        session_id: &str,
        agent_id: &str,
        working_dir: Option<String>,
    ) -> Result<Self, DbError> {
        let latest = db.latest_agent_checkpoint(run_id).await?;
        if let Some(checkpoint) = latest.as_ref()
            && (checkpoint.session_id != session_id || checkpoint.agent_id != agent_id)
        {
            return Err(DbError::Invalid("CHECKPOINT_OWNER_MISMATCH".to_owned()));
        }
        let next_seq = latest
            .as_ref()
            .map_or(0, |checkpoint| checkpoint.seq.saturating_add(1));
        Ok(Self {
            report_binding: None,
            run_id: run_id.to_owned(),
            session_id: session_id.to_owned(),
            agent_id: agent_id.to_owned(),
            next_seq,
            working_dir,
            personal_memory_section: None,
            turn_count: latest.as_ref().map_or(0, |checkpoint| {
                u32::try_from(checkpoint.turn_count).unwrap_or(u32::MAX)
            }),
            tool_call_count: latest.as_ref().map_or(0, |checkpoint| {
                u32::try_from(checkpoint.tool_call_count).unwrap_or(u32::MAX)
            }),
            tokens_consumed: latest
                .as_ref()
                .map_or(0, |checkpoint| checkpoint.tokens_consumed.max(0)),
        })
    }

    /// Root preferences are per-request projections. Keep them out of stored
    /// system prompts, including checkpoints exported with a project.
    pub(crate) fn set_personal_memory_section(&mut self, section: Option<String>) {
        self.personal_memory_section = section;
    }

    pub(crate) fn note_turn(&mut self, usage_tokens: i64) {
        self.turn_count = self.turn_count.saturating_add(1);
        self.tokens_consumed = self.tokens_consumed.saturating_add(usage_tokens.max(0));
    }

    /// A rejected request still owns its physical usage. The replacement
    /// request continues the same logical turn, including on a final report.
    pub(crate) fn retry_current_turn(&mut self) {
        self.turn_count -= 1;
    }

    /// Returns true when this completion crossed a ten-tool checkpoint boundary.
    pub(crate) fn note_tools(&mut self, completed: usize) -> bool {
        let before = self.tool_call_count / 10;
        self.tool_call_count = self
            .tool_call_count
            .saturating_add(u32::try_from(completed).unwrap_or(u32::MAX));
        self.tool_call_count / 10 > before
    }

    pub(crate) const fn turn_cadence_due(&self) -> bool {
        self.turn_count > 0 && self.turn_count.is_multiple_of(5)
    }

    /// Persist a bounded checkpoint. Sequence advancement occurs only after the
    /// database write succeeds, so transient failures can be retried idempotently.
    pub(crate) async fn save(
        &mut self,
        db: &Db,
        request: &ChatRequest,
        reason: CheckpointReason<'_>,
        terminal_reason: Option<&str>,
    ) -> Result<(), DbError> {
        let (messages, mut restorable, mut truncated) = checkpoint_messages(&request.messages);
        let (system_prompt, system_truncated) =
            request.system_text().map_or((None, false), |text| {
                if let Some(section) = &self.personal_memory_section {
                    if !text.contains(section) {
                        return (None, true);
                    }
                    let sanitized = text.replace(section, "[personal memory omitted]");
                    return (Some(redact_and_bound(&sanitized, MAX_SYSTEM_CHARS).0), true);
                }
                let (text, truncated) = redact_and_bound(&text, MAX_SYSTEM_CHARS);
                (Some(text), truncated)
            });
        truncated |= system_truncated;
        restorable &= !system_truncated;

        let mut payload = json!({
            "schemaVersion": CHECKPOINT_SCHEMA_VERSION,
            "kind": "contextCheckpoint",
            "reason": reason.as_str(),
            "restorable": restorable,
            "truncated": truncated,
            "model": request.model,
            "maxTokens": request.max_tokens,
            "currentUserMessageId": request.current_user_message_id,
            "thinking": format!("{:?}", request.thinking),
            "systemPrompt": system_prompt,
            "messages": messages,
            "terminalReason": terminal_reason,
        });
        if let CheckpointReason::ReportReady(binding) | CheckpointReason::FamilyReady(binding) =
            reason
        {
            payload["reportBinding"] = json!(binding);
        }
        let mut checkpoint = zk_db::new_agent_checkpoint(
            &self.run_id,
            &self.session_id,
            &self.agent_id,
            self.next_seq,
            payload,
        );
        // At the dependency barrier the provider and tool batch are complete,
        // but the enclosing turn only increments its cursor after the wait.
        checkpoint.turn_count = i64::from(self.turn_count)
            + i64::from(matches!(reason, CheckpointReason::FamilyReady(_)));
        checkpoint.tool_call_count = i64::from(self.tool_call_count);
        checkpoint.tokens_consumed = self.tokens_consumed;
        checkpoint.working_dir.clone_from(&self.working_dir);
        db.save_agent_checkpoint(&checkpoint).await?;
        self.next_seq = self.next_seq.saturating_add(1);
        Ok(())
    }
}

fn checkpoint_messages(messages: &[ChatMessage]) -> (Vec<Value>, bool, bool) {
    // A handoff is re-projected from its sealed source after recovery. It must
    // neither consume a history slot nor turn a complete checkpoint into a tail.
    let mut history = messages
        .iter()
        .rev()
        .filter(|message| !crate::context::handoff::is_projection(message));
    let mut truncated = false;
    let mut values: Vec<_> = history
        .by_ref()
        .take(MAX_CHECKPOINT_MESSAGES)
        .map(|message| {
            let (content, content_truncated) =
                redact_and_bound(&message.content, MAX_MESSAGE_CHARS);
            let (thinking, thinking_truncated) =
                message
                    .thinking
                    .as_deref()
                    .map_or((None, false), |thinking| {
                        let (value, was_truncated) = redact_and_bound(thinking, MAX_MESSAGE_CHARS);
                        (Some(value), was_truncated)
                    });
            let state_too_large = message.provider_state.as_ref().is_some_and(|state| {
                serde_json::to_string(state)
                    .map_or(true, |text| text.chars().count() > MAX_MESSAGE_CHARS)
            });
            truncated |= state_too_large;
            truncated |= content_truncated || thinking_truncated;
            let tool_calls = message
                .tool_calls
                .iter()
                .map(|call| {
                    let (arguments, arguments_truncated) =
                        redact_and_bound(&call.arguments, MAX_ARGUMENT_CHARS);
                    truncated |= arguments_truncated;
                    json!({
                        "id": call.id,
                        "name": call.name,
                        "arguments": arguments,
                    })
                })
                .collect::<Vec<_>>();
            let images = message
                .images
                .iter()
                .map(|image| {
                    json!({
                        "mediaType": image.media_type,
                        "hadInlineData": image.data.is_some(),
                        "hadUrl": image.url.is_some(),
                    })
                })
                .collect::<Vec<_>>();
            json!({
                "role": message.role.as_str(),
                "metadata": message.metadata,
                "content": content,
                "thinking": thinking,
                "providerState": if state_too_large {None} else {message.provider_state.as_ref()},
                "toolCalls": tool_calls,
                "toolCallId": message.tool_call_id,
                "images": images,
            })
        })
        .collect();
    values.reverse();
    truncated |= history.next().is_some();
    let restorable = !truncated && zk_db::checkpoint_messages_are_replayable(&values);
    (values, restorable, truncated)
}

/// Reconstruct the provider-neutral conversation from a checkpoint that has
/// already passed the database recovery proof gate.
pub(crate) fn restore_checkpoint_messages(checkpoint: &Value) -> Result<Vec<ChatMessage>, String> {
    if checkpoint.get("kind").and_then(Value::as_str) != Some("contextCheckpoint")
        || checkpoint.get("restorable").and_then(Value::as_bool) != Some(true)
        || checkpoint.get("truncated").and_then(Value::as_bool) != Some(false)
    {
        return Err("RECOVERY_CHECKPOINT_NOT_RESTORABLE".to_owned());
    }
    let messages = checkpoint
        .get("messages")
        .and_then(Value::as_array)
        .ok_or_else(|| "RECOVERY_CHECKPOINT_MESSAGES_MISSING".to_owned())?;
    if messages.is_empty() {
        return Err("RECOVERY_CHECKPOINT_MESSAGES_EMPTY".to_owned());
    }
    // A family report adds results that were not present when the original
    // checkpoint was bounded and redacted. Never silently clip those results.
    if checkpoint["reason"] == "familyReady"
        && (messages.len() > MAX_CHECKPOINT_MESSAGES
            || messages.iter().any(|m| {
                m["metadata"]["taskResult"] == true
                    && m["content"]
                        .as_str()
                        .is_none_or(|text| redact_and_bound(text, MAX_MESSAGE_CHARS).1)
            }))
    {
        return Err("FAMILY_RECEIPT_NOT_RESTORABLE".to_owned());
    }
    if !zk_db::checkpoint_messages_are_replayable(messages) {
        return Err("RECOVERY_CHECKPOINT_NOT_RESTORABLE".to_owned());
    }
    messages
        .iter()
        .map(|value| {
            let role = match value.get("role").and_then(Value::as_str) {
                Some("system") => Role::System,
                Some("user") => Role::User,
                Some("assistant") => Role::Assistant,
                Some("tool") => Role::Tool,
                _ => return Err("RECOVERY_CHECKPOINT_ROLE_INVALID".to_owned()),
            };
            let content = value
                .get("content")
                .and_then(Value::as_str)
                .ok_or_else(|| "RECOVERY_CHECKPOINT_CONTENT_INVALID".to_owned())?
                .to_owned();
            let images = value
                .get("images")
                .and_then(Value::as_array)
                .ok_or_else(|| "RECOVERY_CHECKPOINT_IMAGES_INVALID".to_owned())?;
            if !images.is_empty() {
                return Err("RECOVERY_CHECKPOINT_IMAGES_UNSUPPORTED".to_owned());
            }
            let tool_calls = value
                .get("toolCalls")
                .and_then(Value::as_array)
                .ok_or_else(|| "RECOVERY_CHECKPOINT_TOOL_CALLS_INVALID".to_owned())?
                .iter()
                .map(|call| {
                    Ok(ToolCallRequest {
                        id: call
                            .get("id")
                            .and_then(Value::as_str)
                            .ok_or_else(|| "RECOVERY_CHECKPOINT_TOOL_ID_INVALID".to_owned())?
                            .to_owned(),
                        name: call
                            .get("name")
                            .and_then(Value::as_str)
                            .ok_or_else(|| "RECOVERY_CHECKPOINT_TOOL_NAME_INVALID".to_owned())?
                            .to_owned(),
                        arguments: call
                            .get("arguments")
                            .and_then(Value::as_str)
                            .ok_or_else(|| "RECOVERY_CHECKPOINT_TOOL_ARGUMENTS_INVALID".to_owned())?
                            .to_owned(),
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            Ok(ChatMessage {
                metadata: value.get("metadata").filter(|v| !v.is_null()).cloned(),
                provider_state: value
                    .get("providerState")
                    .filter(|state| !state.is_null())
                    .map(|state| serde_json::from_value(state.clone()))
                    .transpose()
                    .map_err(|_| "invalid provider state in checkpoint".to_owned())?,
                role,
                content,
                images: Vec::new(),
                thinking: value
                    .get("thinking")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                tool_calls,
                tool_call_id: value
                    .get("toolCallId")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            })
        })
        .collect()
}

/// Remove likely secret-bearing lines and cap by Unicode scalar count (never split
/// UTF-8). Redaction itself makes a checkpoint non-exact and therefore truncated.
fn redact_and_bound(value: &str, max_chars: usize) -> (String, bool) {
    let mut redacted = false;
    let filtered = value
        .split_inclusive('\n')
        .map(|line| {
            let lower = line.to_ascii_lowercase();
            if [
                "authorization:",
                "api_key",
                "apikey",
                "password",
                "secret",
                "cookie:",
                "access_token",
                "refresh_token",
            ]
            .iter()
            .any(|marker| lower.contains(marker))
            {
                redacted = true;
                if line.ends_with('\n') {
                    "[REDACTED]\n"
                } else {
                    "[REDACTED]"
                }
            } else {
                line
            }
        })
        .collect::<String>();
    let char_count = filtered.chars().count();
    if char_count <= max_chars {
        return (filtered, redacted);
    }
    let mut bounded = filtered.chars().take(max_chars).collect::<String>();
    bounded.push_str("\n[CHECKPOINT_TRUNCATED]");
    (bounded, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use zk_llm::{ImageSource, ToolCallRequest};

    #[test]
    fn family_receipts_must_fit_the_original_checkpoint_contract() {
        let receipt = ChatMessage::user("observed").with_metadata(Some(json!({"taskResult":true})));
        let (messages, _, _) = checkpoint_messages(&[receipt]);
        let mut cp = json!({
            "reason":"familyReady", "kind":"contextCheckpoint",
            "restorable":true, "truncated":false, "messages":messages
        });
        assert_eq!(restore_checkpoint_messages(&cp).unwrap().len(), 1);
        cp["messages"][0]["content"] = json!("password=synthetic");
        assert!(restore_checkpoint_messages(&cp).is_err());
        cp["messages"] = json!(vec![messages[0].clone(); MAX_CHECKPOINT_MESSAGES + 1]);
        assert!(restore_checkpoint_messages(&cp).is_err());
    }

    #[test]
    fn transient_handoff_is_reloaded_from_sealed_binding_not_checkpointed() {
        let reference = ChatMessage::user("historical secret")
            .with_metadata(Some(serde_json::json!({"historicalHandoff":true})));
        let mut messages = vec![reference];
        messages.extend((0..MAX_CHECKPOINT_MESSAGES).map(|n| ChatMessage::user(n.to_string())));
        let (records, restorable, truncated) = checkpoint_messages(&messages);
        assert!(restorable && !truncated);
        assert_eq!(records.len(), MAX_CHECKPOINT_MESSAGES);
        assert_eq!(records[0]["content"], "0");

        messages.push(ChatMessage::user("last"));
        let (records, restorable, truncated) = checkpoint_messages(&messages);
        assert!(!restorable && truncated);
        assert_eq!(records.len(), MAX_CHECKPOINT_MESSAGES);
        assert_eq!(records[0]["content"], "1");
        assert_eq!(records.last().unwrap()["content"], "last");
    }

    #[test]
    fn exact_recovery_requires_closed_tool_batches_even_if_marked_restorable() {
        let call = |id: &str| ToolCallRequest {
            id: id.to_owned(),
            name: "Agent".to_owned(),
            arguments: "{}".to_owned(),
        };
        let pair = ChatMessage::assistant_tool_calls("", vec![call("a"), call("b")]);
        let a = ChatMessage::tool("a", "done");
        let b = ChatMessage::tool_result("b", "failed", true);
        for invalid in [
            vec![pair.clone()],
            vec![
                pair.clone(),
                a.clone(),
                ChatMessage::user("next"),
                b.clone(),
            ],
            vec![pair.clone(), a.clone(), b.clone(), b.clone()],
            vec![a.clone()],
            vec![
                ChatMessage::assistant_tool_calls("", vec![call("a"), call("a")]),
                a.clone(),
            ],
        ] {
            let (messages, restorable, truncated) = checkpoint_messages(&invalid);
            assert!(!restorable && !truncated);
            let inconsistent = json!({
                "kind":"contextCheckpoint", "restorable":true, "truncated":false, "messages":messages
            });
            assert!(restore_checkpoint_messages(&inconsistent).is_err());
        }
        let valid = [pair.clone(), a.clone(), b.clone(), pair, a, b];
        let (messages, restorable, truncated) = checkpoint_messages(&valid);
        let checkpoint = json!({
            "kind":"contextCheckpoint", "restorable":restorable, "truncated":truncated, "messages":messages
        });
        assert_eq!(restore_checkpoint_messages(&checkpoint).unwrap(), valid);
    }

    #[test]
    fn restorable_checkpoint_round_trips_mixed_line_endings_and_final_newlines() {
        let input = [
            ChatMessage::user("保留下面文件的格式\r\n一\n二\r\n"),
            ChatMessage::assistant_tool_calls(
                "",
                vec![ToolCallRequest {
                    id: "read".to_owned(),
                    name: "Read".to_owned(),
                    arguments: "{\r\n}\n".to_owned(),
                }],
            ),
            ChatMessage::tool("read", "first\r\nlast\n\n"),
        ];
        let (messages, restorable, truncated) = checkpoint_messages(&input);
        let checkpoint = json!({
            "kind": "contextCheckpoint",
            "messages": messages,
            "restorable": restorable,
            "truncated": truncated,
        });
        assert_eq!(restore_checkpoint_messages(&checkpoint).unwrap(), input);
    }

    #[test]
    fn typed_checkpoint_redacts_secrets_and_marks_images_non_restorable() {
        let messages = vec![
            ChatMessage::user("hello\nAuthorization: Bearer private"),
            ChatMessage::user_with_images(
                "look",
                vec![ImageSource {
                    media_type: "image/png".to_owned(),
                    data: Some("private-base64".to_owned()),
                    url: None,
                }],
            ),
        ];
        let (value, restorable, truncated) = checkpoint_messages(&messages);
        assert!(!restorable);
        assert!(truncated, "redaction must prevent exact automatic restore");
        assert_eq!(value[0]["content"], "hello\n[REDACTED]");
        assert_eq!(value[1]["images"][0]["hadInlineData"], true);
        assert!(!value[1].to_string().contains("private-base64"));
    }

    #[test]
    fn oversized_content_and_arguments_are_bounded_without_splitting_utf8() {
        let message = ChatMessage::assistant_tool_calls(
            "中".repeat(MAX_MESSAGE_CHARS + 1),
            vec![ToolCallRequest {
                id: "call-1".to_owned(),
                name: "Read".to_owned(),
                arguments: "界".repeat(MAX_ARGUMENT_CHARS + 1),
            }],
        );
        let (value, restorable, truncated) = checkpoint_messages(&[message]);
        assert!(!restorable);
        assert!(truncated);
        assert!(
            value[0]["content"]
                .as_str()
                .unwrap()
                .ends_with("[CHECKPOINT_TRUNCATED]")
        );
        assert!(
            value[0]["toolCalls"][0]["arguments"]
                .as_str()
                .unwrap()
                .ends_with("[CHECKPOINT_TRUNCATED]")
        );
    }

    #[tokio::test]
    async fn successful_writes_advance_sequence_and_capture_counters() {
        let db = Db::open_in_memory().expect("db");
        let session = db
            .create_session("kimi-k3", "/tmp/project")
            .await
            .expect("session");
        let task_id = uuid::Uuid::new_v4().to_string();
        let run_id = uuid::Uuid::new_v4().to_string();
        let submitted = db
            .create_task_with_run(&zk_db::CreateTaskWithRun {
                task_id: task_id.clone(),
                run_id: run_id.clone(),
                root_session_id: session.id.clone(),
                transcript_session_id: session.id.clone(),
                parent_task_id: None,
                parent_run_id: None,
                creator_tool_use_id: None,
                ordinal: 0,
                description: "checkpoint test".to_owned(),
                prompt: Some("hello".to_owned()),
                task_type: "agent".to_owned(),
                model: "kimi-k3".to_owned(),
                working_dir: "/tmp/project".to_owned(),
                execution_config_json: "{}".to_owned(),
                startup_epoch: 1,
            })
            .await
            .expect("task and run");
        assert_eq!(
            db.claim_task_run_cas(&task_id, &run_id, submitted.task.version)
                .await
                .expect("claim"),
            zk_db::CasOutcome::Applied
        );
        let mut state = ContextCheckpointState::load(
            &db,
            &run_id,
            &session.id,
            "agent-context",
            Some("/tmp/project".to_owned()),
        )
        .await
        .expect("state");
        state.note_turn(7);
        assert!(state.note_tools(10));
        let request = ChatRequest::new("kimi-k3").with_message(ChatMessage::user("hello"));
        state
            .save(&db, &request, CheckpointReason::TurnCadence, None)
            .await
            .expect("first");
        state
            .save(&db, &request, CheckpointReason::Terminal, Some("end_turn"))
            .await
            .expect("second");
        let stored = db
            .latest_agent_checkpoint(&run_id)
            .await
            .expect("load")
            .expect("checkpoint");
        assert_eq!(stored.seq, 1);
        assert_eq!(stored.turn_count, 1);
        assert_eq!(
            db.find_run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap()
                .turn_count,
            1
        );
        assert_eq!(stored.tool_call_count, 10);
        assert_eq!(stored.tokens_consumed, 7);
        assert_eq!(stored.messages["reason"], "terminal");
    }
}
