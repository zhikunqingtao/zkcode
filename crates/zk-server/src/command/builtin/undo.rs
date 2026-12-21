//! Restore verified overwrites from the latest assistant batch. Keep user
//! messages, tool receipts and newly created files available for review.

use std::fmt::Write as _;

use futures::future::BoxFuture;

use crate::command::context::CommandContext;
use crate::command::traits::{Command, CommandResult, CommandType};

/// `/undo` 命令。
pub(super) struct UndoCommand;

impl Command for UndoCommand {
    fn name(&self) -> &'static str {
        "undo"
    }

    fn description(&self) -> &'static str {
        "Restore the latest verified file overwrites. Keep new files and chat history"
    }

    fn command_type(&self) -> CommandType {
        CommandType::Local
    }

    fn execute<'a>(
        &'a self,
        args: &'a str,
        ctx: &'a CommandContext,
    ) -> BoxFuture<'a, CommandResult> {
        Box::pin(async move {
            if !args.trim().is_empty() {
                return CommandResult::error(
                    "/undo takes no arguments. Use /rewind to select individual files.",
                );
            }
            if ctx.session_id.trim().is_empty() {
                return CommandResult::error("No active session.");
            }

            let _reservation = if let Some(conversation) = ctx.state.conversation() {
                let Some(guard) = conversation.try_reserve_session_mutation(&ctx.session_id) else {
                    return CommandResult::error(
                        "Session is currently executing; undo was not applied.",
                    );
                };
                Some(guard)
            } else {
                None
            };
            if let Err(error) = ctx.state.db.ensure_session_idle(&ctx.session_id).await {
                return CommandResult::error(format!("Undo was not applied: {error}"));
            }

            let Some(result) = ctx.state.file_history.undo_last(&ctx.session_id).await else {
                return CommandResult::text("Nothing to undo — no recent file changes found.");
            };
            let mut text = if result.success {
                format!(
                    "Undo complete — restored {} file(s). Conversation retained.",
                    result.restored_files.len()
                )
            } else {
                format!(
                    "Undo incomplete — restored {} file(s). {}. Review /rewind before continuing.",
                    result.restored_files.len(),
                    result.errors.join(", ")
                )
            };
            for file in &result.restored_files {
                let _ = write!(text, "\n  • {file}");
            }
            for file in &result.skipped_files {
                let _ = write!(text, "\n  Unchanged: {file}");
            }
            if result.success {
                CommandResult::text(text)
            } else {
                CommandResult::error(text)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::command::traits::CommandResult;
    use crate::command::{CommandContext, CommandRegistry};
    use crate::state::AppState;

    async fn run(session_id: &str) -> CommandResult {
        let ctx = CommandContext::of(session_id, "/tmp", "kimi-k3", AppState::for_tests());
        let registry = CommandRegistry::with_builtin_commands();
        let cmd = registry.find_command("undo").expect("registered");
        cmd.execute("", &ctx).await
    }

    #[tokio::test]
    async fn blank_session_returns_error() {
        let result = run("   ").await;
        assert_eq!(result, CommandResult::error("No active session."));
    }

    #[tokio::test]
    async fn no_transactions_returns_nothing_to_undo() {
        let result = run("s-1").await;
        assert_eq!(
            result,
            CommandResult::text("Nothing to undo — no recent file changes found.")
        );
    }

    #[tokio::test]
    async fn undo_shares_query_reservation_and_rejects_durable_background_work() {
        let state = AppState::for_tests();
        let session = state.db.create_session("test-model", "/tmp").await.unwrap();
        let engine = crate::engine_bridge::wire_engine(&state);
        let reservation = engine.try_reserve_session_mutation(&session.id).unwrap();
        let ctx = CommandContext::of(&session.id, "/tmp", "test-model", state.clone());
        let command = state.commands.find_command("undo").unwrap();
        assert!(
            matches!(command.execute("", &ctx).await, CommandResult::Error(message) if message.contains("currently executing"))
        );
        assert!(engine.try_reserve_session_mutation(&session.id).is_none());
        drop(reservation);
        state
            .db
            .start_run("background-run", &session.id, None, None, "test-model")
            .await
            .unwrap();
        assert!(
            matches!(command.execute("", &ctx).await, CommandResult::Error(message) if message.contains("active tasks"))
        );
        // A refused command must release the reservation, without cancelling the run.
        assert!(engine.try_reserve_session_mutation(&session.id).is_some());
        assert_eq!(
            state
                .db
                .find_run_by_id("background-run")
                .await
                .unwrap()
                .unwrap()
                .status,
            "running"
        );
    }
}
