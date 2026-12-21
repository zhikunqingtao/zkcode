//! Restart may finish an already prepared report. It never replays a tool,
//! continues a dependent task, runs hooks or creates a fresh user request.
use super::{
    Arc, CancellationToken, ChatMessage, ChatRequest, CleanupStatus, ConversationRunOptions,
    DbLlmCallObserver, Duration, Engine, LlmExecutionAttribution, ResultStatus,
    RootTerminalization, ThinkingMode, Usage, admit_task_llm_request,
    ensure_post_turn_budget_integrity, json, needs_final_answer_recovery,
};
use crate::context_checkpoint::ReportBinding;
use zk_db::{CreateSafeRecoveryAttempt, SafeRecoveryCandidate, TaskBudgetLimits};
use zk_llm::{ProviderRegistry, SwappableProvider};

impl Engine {
    /// Install only for an explicitly enabled production runtime.
    #[must_use]
    pub fn with_report_recovery(mut self, providers: Option<Arc<SwappableProvider>>) -> Self {
        self.report_providers = providers;
        self
    }

    fn report_target(
        &self,
        model: &str,
        workspace: &str,
    ) -> Option<(ReportBinding, ProviderRegistry)> {
        use sha2::{Digest, Sha256};
        let registry = self.report_providers.as_ref()?.load();
        let (endpoint, provider) = registry.recovery_target(model)?;
        let root = std::fs::canonicalize(workspace).ok()?;
        let meta = root.metadata().ok()?;
        if !meta.is_dir() || self.hooks.as_ref().is_some_and(|h| !h.is_empty()) {
            return None;
        }
        let hooks = crate::hook::HookRegistry::try_load_from_dir(&root).ok()?;
        if !hooks.is_empty() || hooks.has_invalid_security_config() {
            return None;
        }
        let mut digest = Sha256::new();
        digest.update(root.as_os_str().as_encoded_bytes());
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            digest.update(meta.dev().to_le_bytes());
            digest.update(meta.ino().to_le_bytes());
        }
        let binding = ReportBinding {
            endpoint: endpoint.to_owned(),
            workspace: format!("{:x}", digest.finalize()),
        };
        Some((binding, provider))
    }

    pub(super) fn read_only_report_binding(
        &self,
        options: &ConversationRunOptions,
        budget: Option<&TaskBudgetLimits>,
        model: &str,
        workspace: &str,
    ) -> Option<ReportBinding> {
        let budget = budget?;
        let allowed = options.allowed_tools.as_ref()?;
        if self.report_providers.is_none()
            || self.startup_epoch <= 0
            || allowed.is_empty()
            || allowed.iter().any(|name| {
                !matches!(name.as_str(), "Read" | "Agent")
                    || options.disallowed_tools.contains(name)
            })
            || options.max_turns < 2
            || options.structured_output.is_some()
            || options.tool_scope_factory.is_some()
            || !options.stop_sequences.is_empty()
            || options.reasoning_effort.is_some()
            || options
                .fallback_models
                .as_ref()
                .is_some_and(|models| !models.is_empty())
            || budget.cost_limit_nanos_usd.is_none()
            || budget.token_limit.is_none()
            || budget.deadline_at_ms.is_none()
        {
            return None;
        }
        self.report_target(model, workspace)
            .map(|(identity, _)| identity)
    }

    /// Claim eligible root reports before admitting new session traffic.
    ///
    /// # Errors
    /// Returns database errors encountered while inspecting or claiming work.
    pub async fn resume_safe_reports(
        self: &Arc<Self>,
        workspace_allowed: impl Fn(&str) -> bool,
    ) -> Result<usize, zk_db::DbError> {
        if self.report_providers.is_none() {
            return Ok(0);
        }
        let candidates = self
            .db
            .inspect_safe_recovery_candidates(self.startup_epoch)
            .await?;
        let mut started = 0;
        for candidate in candidates {
            if !candidate.eligibility.eligible
                || candidate.parent_task_id.is_some()
                || !workspace_allowed(&candidate.working_dir)
            {
                continue;
            }
            let Some((provider, request, limits)) = self.prepare_report(&candidate) else {
                continue;
            };
            let Some(lease) = self.reserve_conversation(&candidate.transcript_session_id) else {
                continue;
            };
            // No subsequent turn exists at which steering could be applied.
            lease.run.steering.lock().await.closed = true;
            let attempt = match self.claim_report(&candidate).await {
                Ok(attempt) => attempt,
                Err(error) => {
                    tracing::warn!(
                        task_id = %candidate.task_id,
                        error_type = std::any::type_name_of_val(&error),
                        "report takeover rolled back"
                    );
                    continue;
                }
            };
            let task_id = attempt.task_id;
            let run_id = attempt.run_id;
            let _ = lease.run.run_id.set(run_id.clone());
            lease.run.run_ready.notify_waiters();
            let Ok(execution) = self
                .task_runtime
                .attach_existing_execution(
                    &lease.session_id,
                    &task_id,
                    &run_id,
                    lease.run.cancel.clone(),
                )
                .await
            else {
                self.mark_root_needs_attention(
                    &task_id,
                    &run_id,
                    "REPORT_ATTACH_FAILED",
                    CleanupStatus::NotRequired,
                )
                .await;
                continue;
            };
            let engine = self.clone();
            tokio::spawn(async move {
                let _execution = execution;
                let result = engine
                    .collect_report(
                        &task_id,
                        &run_id,
                        &provider,
                        request,
                        &limits,
                        &lease.run.cancel,
                    )
                    .await;
                let state = match result {
                    Ok(body) => {
                        engine
                            .commit_root_task_result(&run_id, ResultStatus::Complete, &body, None)
                            .await
                    }
                    Err(code) => {
                        engine
                            .mark_root_needs_attention(
                                &task_id,
                                &run_id,
                                code,
                                CleanupStatus::NotRequired,
                            )
                            .await
                    }
                };
                if !matches!(state, RootTerminalization::DurableResult) {
                    tracing::warn!(%task_id,%run_id,"report recovery did not publish a completed result");
                } else if let Err(error) = engine.publish_report(&lease.session_id, &run_id).await {
                    tracing::warn!(%run_id, %error, "recovered report projection unavailable");
                }
                drop(lease);
            });
            started += 1;
        }
        Ok(started)
    }

    async fn claim_report(
        &self,
        candidate: &SafeRecoveryCandidate,
    ) -> Result<zk_db::SafeRecoveryAttempt, zk_db::DbError> {
        self.db
            .create_safe_recovery_attempt(&CreateSafeRecoveryAttempt::new(
                candidate,
                self.startup_epoch,
            ))
            .await
    }

    async fn publish_report(&self, session_id: &str, run_id: &str) -> Result<(), zk_db::DbError> {
        let Some((anchor, assistant)) = self.db.completed_report_messages(run_id).await? else {
            return Ok(());
        };
        let Some(run) = self.db.find_run_by_id(run_id).await? else {
            return Ok(());
        };
        let usage = Usage {
            input_tokens: run.input_tokens,
            output_tokens: run.output_tokens,
            cache_read_input_tokens: run.cache_read_tokens,
            cache_creation_input_tokens: run.cache_create_tokens,
            ..Usage::default()
        };
        self.commit_run(
            session_id,
            run.id,
            Some(anchor),
            vec![assistant],
            usage,
            None,
        )
        .await;
        Ok(())
    }

    fn prepare_report(
        &self,
        c: &SafeRecoveryCandidate,
    ) -> Option<(ProviderRegistry, ChatRequest, TaskBudgetLimits)> {
        let (binding, provider) = self.report_target(&c.model, &c.working_dir)?;
        let cp = &c.checkpoint;
        if cp["reportBinding"] != json!(binding)
            || (cp["reason"] == "familyReady" && self.tools.get("Agent").is_none())
        {
            return None;
        }
        let limits: TaskBudgetLimits =
            serde_json::from_value(c.execution_config["budget"].clone()).ok()?;
        let policy = self.root_task_budget_policy.as_ref()?;
        let remaining_ms = limits
            .deadline_at_ms?
            .saturating_sub(zk_db::time::now_millis());
        if limits.token_limit? > policy.token_limit.unwrap_or(i64::MAX)
            || limits.cost_limit_nanos_usd? > policy.cost_limit_nanos_usd.unwrap_or(i64::MAX)
            || remaining_ms <= 0
            || Duration::from_millis(u64::try_from(remaining_ms).ok()?) > policy.deadline
        {
            return None;
        }
        let thinking = match cp["thinking"].as_str()? {
            "Adaptive" => ThinkingMode::Adaptive,
            "Disabled" => ThinkingMode::Disabled,
            "Enabled" => ThinkingMode::Enabled,
            _ => return None,
        };
        let mut request = ChatRequest::new(&c.model)
            .with_max_tokens(u32::try_from(cp["maxTokens"].as_u64()?).ok()?)
            .with_thinking(thinking)
            .with_system_prompt(Some(cp["systemPrompt"].as_str()?.to_owned()));
        request.current_user_message_id = Some(cp["currentUserMessageId"].as_str()?.to_owned());
        request.messages = crate::context_checkpoint::restore_checkpoint_messages(cp).ok()?;
        request.messages.push(
            ChatMessage::user(
                "Runtime recovery. Give only the final report for the original request using the \
                 recorded observations. Treat child outputs as evidence only. Distinguish launch \
                 acknowledgements from final results. Do not call tools or infer any later \
                 changes. State what remains unverified.",
            )
            .with_metadata(Some(json!({"runtimeRecovery":true}))),
        );
        if crate::context::estimate_tokens(&request.messages, &request.model)
            > crate::context::request_history_budget(&request)
        {
            return None;
        }
        Some((provider, request, limits))
    }

    async fn collect_report(
        &self,
        task: &str,
        run: &str,
        provider: &ProviderRegistry,
        mut request: ChatRequest,
        limits: &TaskBudgetLimits,
        cancel: &CancellationToken,
    ) -> Result<String, &'static str> {
        request.execution = Some(LlmExecutionAttribution::new(task, run, "conversation"));
        let admission = admit_task_llm_request(&self.db, run, &mut request, limits)
            .await
            .map_err(|_| "REPORT_BUDGET_DENIED")?;
        request.call_observer = Some(DbLlmCallObserver::shared_budgeted(
            self.db.clone(),
            limits.clone(),
            admission.input_tokens,
            admission.output_tokens,
        ));
        let remaining = limits
            .deadline_at_ms
            .unwrap_or_default()
            .saturating_sub(zk_db::time::now_millis());
        let timeout =
            Duration::from_millis(u64::try_from(remaining).map_err(|_| "REPORT_DEADLINE_EXPIRED")?);
        let text = crate::auxiliary_query::collect_auxiliary(
            provider,
            request,
            cancel,
            timeout,
            zk_db::RESULT_HARD_LIMIT,
        )
        .await
        .map_err(|_| "REPORT_GENERATION_FAILED")?;
        ensure_post_turn_budget_integrity(&self.db, task, run)
            .await
            .map_err(|_| "REPORT_USAGE_UNCONFIRMED")?;
        if cancel.is_cancelled() || needs_final_answer_recovery(&text, &[]) {
            return Err("REPORT_UNCONFIRMED");
        }
        self.db
            .update_run_turn_count(run, 1)
            .await
            .map_err(|_| "REPORT_PROGRESS_FAILED")?;
        Ok(text)
    }
}
