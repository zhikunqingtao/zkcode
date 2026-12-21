//! Java resolves an exact command name before aliases. The standalone
//! /allowed-tools lists catalog preferences; /permissions owns grants.

use std::fmt::Write as _;

use futures::future::BoxFuture;

use crate::api::tool::enabled_tool_descriptions;
use crate::command::context::CommandContext;
use crate::command::traits::{Command, CommandResult, CommandType};

pub(super) struct AllowedToolsCommand;

impl Command for AllowedToolsCommand {
    fn name(&self) -> &'static str {
        "allowed-tools"
    }

    fn description(&self) -> &'static str {
        "列出当前会话工具目录中已开启的工具及说明"
    }

    fn command_type(&self) -> CommandType {
        CommandType::Local
    }

    fn execute<'a>(
        &'a self,
        _args: &'a str,
        ctx: &'a CommandContext,
    ) -> BoxFuture<'a, CommandResult> {
        Box::pin(async move {
            let Ok(tools) = enabled_tool_descriptions(&ctx.state, &ctx.session_id).await else {
                return CommandResult::error("无法读取当前会话的工具目录，请检查会话状态。");
            };
            let mut output = format!(
                "当前会话工具目录已开启 {} 项。开关影响此后新建的根任务及继承其工具范围的子任务，不改变运行中的任务。实际可用工具还受任务范围和权限限制，可用 /permissions 查看权限。\n",
                tools.len()
            );
            for (name, description) in tools {
                let _ = writeln!(output, "- {name} · {description}");
            }
            CommandResult::text(output)
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::command::{CommandContext, CommandResult, CommandType};
    use crate::state::AppState;

    #[tokio::test]
    async fn directory_is_distinct_from_permission_rules_and_respects_session_switches() {
        let state = AppState::for_tests();
        let cmd = state.commands.find_command("allowed-tools").unwrap();
        assert_eq!(cmd.name(), "allowed-tools");
        assert_eq!(cmd.command_type(), CommandType::Local);
        let permissions = state.commands.find_command("permissions").unwrap();
        assert_eq!(permissions.name(), "permissions");
        assert_eq!(permissions.command_type(), CommandType::LocalJsx);
        let read = state.tools().get("Read").unwrap().spec();
        let line = format!("- Read · {}", read.description);
        state
            .tool_session_state
            .set_tool_state("one", "Read", false);
        for (session, enabled) in [("one", false), ("two", true)] {
            let root = "/tmp/zkcode-allowed-tools";
            state
                .db
                .create_session_with_id(session, "fixture", root)
                .await
                .unwrap();
            let context = CommandContext::of(session, root, "fixture", state.clone());
            let CommandResult::Text(output) = cmd.execute("", &context).await else {
                panic!("tool listing must be a local text result");
            };
            assert_eq!(output.contains(&line), enabled);
            assert!(output.contains("- Bash · "));
            assert!(output.contains("不改变运行中的任务"));
            assert!(output.contains("/permissions"));
            assert!(!output.contains("Permission Settings:"));
        }
        assert_eq!(
            state.tool_session_state.tool_state("one", "Read"),
            Some(false)
        );
        assert_eq!(state.tool_session_state.tool_state("two", "Read"), None);
    }

    #[tokio::test]
    async fn missing_session_does_not_disclose_the_global_catalog() {
        let state = AppState::for_tests();
        let cmd = state.commands.find_command("allowed-tools").unwrap();
        let context = CommandContext::of("missing", "/tmp", "fixture", state);
        assert!(matches!(
            cmd.execute("", &context).await,
            CommandResult::Error(_)
        ));
    }
}
