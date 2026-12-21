//! Schedule contiguous independent calls without moving a read across a write.
//! Both root and child runs persist the whole batch before scheduling. The
//! current group drains (including postprocessing) before the next admission.
use super::{CallEnv, HookContext, HookEvent, HookService};
use super::{FlushedCall, ToolCallTracker, ToolInvocationCursor, ToolInvocationStatus, ToolOutput};
use std::collections::{HashMap, HashSet};
use zk_tools::BatchMode;

pub(super) struct ToolBatch<'a> {
    remaining: &'a [FlushedCall],
    invalid: Option<(&'a str, String)>,
    skipped: HashSet<&'a str>,
}

impl<'a> ToolBatch<'a> {
    pub(super) fn new(
        calls: &'a [FlushedCall],
        invocations: &HashMap<String, ToolInvocationCursor>,
        available: &[String],
    ) -> Self {
        let invalid = calls.iter().find_map(|call| {
            let cursor = invocations.get(&call.id)?;
            if cursor.binding.is_some() {
                return None;
            }
            let detail = unknown_tool_message(&call.name, available);
            let message = format!(
                "INVALID_TOOL_CALL_BATCH: {detail}; no tools in this batch were executed. Correct the tool names before continuing."
            );
            Some((call.id.as_str(), message))
        });
        Self {
            remaining: calls,
            invalid,
            skipped: HashSet::new(),
        }
    }

    pub(super) fn remaining_len(&self) -> usize {
        self.remaining.len()
    }

    pub(super) fn can_start(&self) -> bool {
        self.invalid.is_none() && self.skipped.is_empty()
    }

    pub(super) fn next_group(
        &mut self,
        invocations: &HashMap<String, ToolInvocationCursor>,
        hooks: Option<&HookService>,
        env: &CallEnv,
    ) -> Option<&'a [FlushedCall]> {
        let first = self.remaining.first()?;
        let n = if !self.can_start() {
            self.remaining.len()
        } else if self.remaining.len() == 1 {
            1
        } else {
            // A pre-execution transform can change the file or isolation mode.
            // Preserve admission order without speculatively running any hooks.
            let has_pre_hook = hooks.is_some_and(|hooks| {
                let ctx =
                    HookContext::new().with_working_dir(env.working_dir_str().unwrap_or_default());
                hooks.has_lifecycle_hooks(&[HookEvent::PreToolExecution], &ctx)
            });
            if has_pre_hook {
                1
            } else {
                let mode = |call: &FlushedCall| {
                    invocations
                        .get(&call.id)
                        .and_then(|cursor| cursor.binding.as_ref())
                        .map_or(BatchMode::Serial, |binding| {
                            binding.tool().batch_mode(&call.input)
                        })
                };
                let first_mode = mode(first);
                self.remaining
                    .iter()
                    .take_while(|call| {
                        let current = mode(call);
                        current != BatchMode::Serial && current == first_mode
                    })
                    .count()
                    .max(1)
            }
        };
        let (group, tail) = self.remaining.split_at(n);
        self.remaining = tail;
        Some(group)
    }

    pub(super) fn observe(&mut self, cursor: Option<&ToolInvocationCursor>, output: &ToolOutput) {
        if !self.remaining.is_empty()
            && self.skipped.is_empty()
            && cursor
                .and_then(|cursor| cursor.binding.as_ref())
                .is_some_and(|binding| binding.tool().stops_batch(output))
        {
            self.skipped
                .extend(self.remaining.iter().map(|call| call.id.as_str()));
        }
    }

    pub(super) fn unstarted(
        &self,
        call: &FlushedCall,
        revoked: bool,
        unknown_code: &'static str,
        available: impl FnOnce() -> Vec<String>,
    ) -> (ToolOutput, ToolInvocationStatus, &'static str) {
        if self.skipped.contains(call.id.as_str()) {
            let mut output = ToolOutput::error(
                "TOOL_NOT_STARTED: an earlier operation failed. This queued call was not executed. Inspect the earlier result before continuing.",
            );
            output.metadata = Some(serde_json::json!({"structuredResult": {
                "code":"TOOL_NOT_STARTED", "executionStatus":"cancelled", "effectState":"NOT_STARTED"
            }}));
            return (output, ToolInvocationStatus::Cancelled, "TOOL_NOT_STARTED");
        }
        let (message, code) = if let Some((_, message)) = &self.invalid {
            (message.clone(), "INVALID_TOOL_CALL_BATCH")
        } else if revoked {
            (
                "TOOL_CAPABILITY_REVOKED: tool directory or connection changed before execution"
                    .to_owned(),
                "TOOL_CAPABILITY_REVOKED",
            )
        } else {
            (unknown_tool_message(&call.name, &available()), unknown_code)
        };
        (
            ToolOutput::error(message),
            ToolInvocationStatus::Failed,
            code,
        )
    }

    // Count the original cause once. A skipped sibling neither advances nor
    // resets the error streak, regardless of message text from any tool.
    pub(super) fn record_outcome(
        &self,
        tracker: &mut ToolCallTracker,
        call: &FlushedCall,
        denied: &HashSet<&str>,
        is_error: bool,
        content: &str,
    ) {
        if self.skipped.contains(call.id.as_str())
            || self
                .invalid
                .as_ref()
                .is_some_and(|(cause, _)| *cause != call.id)
        {
            tracker.record_not_started(&call.name);
        } else {
            tracker.record_with_recovery(
                &call.name,
                !is_error,
                is_error.then(|| content.to_owned()),
                is_error && !denied.contains(call.id.as_str()),
            );
        }
    }
}

fn unknown_tool_message(name: &str, available: &[String]) -> String {
    let list = available.join(", ");
    format!(
        "<tool_use_error>Error: Tool '{name}' does not exist in this environment. \
         You ONLY have access to these tools: [{list}]. Do NOT attempt to use '{name}' again. \
         Continue solving the problem using ONLY the available tools listed above.</tool_use_error>"
    )
}
