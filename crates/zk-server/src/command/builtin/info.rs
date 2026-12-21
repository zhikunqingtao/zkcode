//! 会话/系统信息族——`/cost`、`/session`、`/status`
//! （旧 `command/impl/CostCommand.java` / `SessionCommand.java` /
//! `StatusCommand.java`）。
//!
//! /cost reads the same physical call snapshot as live updates and reconnect.

use std::fmt::Write as _;

use futures::future::BoxFuture;
use zk_db::{MessageRole, SessionDetail};
use zk_protocol::Usage;

use crate::command::context::CommandContext;
use crate::command::traits::{Command, CommandResult, CommandType};

/// `/cost`——会话成本与 token 用量（旧 `CostCommand`）。
pub(super) struct CostCommand;

impl Command for CostCommand {
    fn name(&self) -> &'static str {
        "cost"
    }

    fn description(&self) -> &'static str {
        "Show session cost and token usage"
    }

    fn command_type(&self) -> CommandType {
        CommandType::Local
    }

    fn supports_non_interactive(&self) -> bool {
        true
    }

    fn execute<'a>(
        &'a self,
        _args: &'a str,
        ctx: &'a CommandContext,
    ) -> BoxFuture<'a, CommandResult> {
        Box::pin(async move {
            let Ok(summary) = ctx.state.db.cost_summary(&ctx.session_id).await else {
                return CommandResult::text("费用未确认（账本读取失败）");
            };
            let usage = summary.usage;
            let mut text = String::from("Session Cost Summary:\n\n");
            let _ = writeln!(
                text,
                "  Total Cost:     {}",
                render_cost(summary.total_cost, &summary.total_pricing_status)
            );
            let _ = writeln!(
                text,
                "  Session Cost:   {}",
                render_cost(summary.session_cost, &summary.session_pricing_status)
            );
            if let Some(cost) = summary.turn_cost {
                let _ = writeln!(text, "  Turn Cost:      ${cost:.4}");
            }
            if !summary.usage_complete {
                let _ = writeln!(text, "  仅含已报告的用量");
            }
            let _ = writeln!(text, "  Input Tokens:   {}", usage.input_tokens);
            let _ = writeln!(text, "  Output Tokens:  {}", usage.output_tokens);
            let _ = writeln!(text, "  Cache Read:     {}", usage.cache_read_input_tokens);
            let _ = writeln!(
                text,
                "  Cache Create:   {}",
                usage.cache_creation_input_tokens
            );
            CommandResult::text(text)
        })
    }
}

fn render_cost(cost: f64, status: &str) -> String {
    match status {
        "known" => format!("${cost:.4}"),
        "unknown" => "费用未知（不完整）".to_owned(),
        _ => "费用未确认（计价状态读取失败）".to_owned(),
    }
}

/// `/session`——当前会话信息（旧 `SessionCommand`）。
///
/// `Turns:` 行在旧实现取 `AppState.session().turnCount()`（每次
/// `executeQuery` 自增的进程内计数器）。落库模型无该列，此处以 **user 角色
/// 消息条数**派生——一轮对话恰有一条用户消息，与旧计数器的增长点一一对应。
pub(super) struct SessionCommand;

impl Command for SessionCommand {
    fn name(&self) -> &'static str {
        "session"
    }

    fn description(&self) -> &'static str {
        "Show session information"
    }

    fn command_type(&self) -> CommandType {
        CommandType::LocalJsx
    }

    fn execute<'a>(
        &'a self,
        _args: &'a str,
        ctx: &'a CommandContext,
    ) -> BoxFuture<'a, CommandResult> {
        Box::pin(async move {
            // 旧实现读全局 AppState，会话缺失时两个计数均为 0（空状态）。
            let detail = load_session(ctx).await;
            let (turns, messages) = detail.as_ref().map_or((0, 0), |detail| {
                let turns = detail
                    .messages
                    .iter()
                    .filter(|record| record.role == MessageRole::User)
                    .count();
                (turns, detail.messages.len())
            });
            // 旧 L31-36 的五行（对齐空格逐字）。
            let mut text = String::from("Session Information:\n\n");
            let _ = writeln!(text, "  ID:        {}", ctx.session_id);
            let _ = writeln!(text, "  Model:     {}", ctx.current_model);
            let _ = writeln!(text, "  Directory: {}", ctx.working_dir);
            let _ = writeln!(text, "  Turns:     {turns}");
            let _ = writeln!(text, "  Messages:  {messages}");
            CommandResult::text(text)
        })
    }
}

/// `/status`（别名 `/info`）——会话与系统状态（旧 `StatusCommand`）。
///
/// 旧输出为中文 Markdown 片段，且**不含** uptime / 活跃会话数（那两项在旧
/// 实现里属 `/api/health`）；本移植按旧输出逐字，不自行扩项。
pub(super) struct StatusCommand;

impl Command for StatusCommand {
    fn name(&self) -> &'static str {
        "status"
    }

    fn aliases(&self) -> &'static [&'static str] {
        &["info"]
    }

    fn description(&self) -> &'static str {
        "显示当前会话和系统状态"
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
            let mut text = String::from("## 系统状态\n\n");
            let _ = writeln!(text, "- 会话 ID: {}", ctx.session_id);
            // 旧 L29-37：会话存在列四项，否则单行「未找到」。
            match load_session(ctx).await {
                Some(detail) => {
                    let _ = writeln!(text, "- 消息数: {}", detail.messages.len());
                    let _ = writeln!(text, "- Token 用量: {}", render_usage(&detail.total_usage));
                    let _ = writeln!(text, "- 工作目录: {}", detail.working_dir);
                    let _ = writeln!(text, "- 当前模型: {}", detail.model);
                }
                None => text.push_str("- 会话状态: 未找到\n"),
            }
            CommandResult::text(text)
        })
    }
}

/// 会话读取（读库失败与「不存在」都退化为 `None`——旧实现读内存态无失败路径，
/// 三条命令的旧行为在会话缺失时均为「按空状态渲染」，故合流到同一分支）。
async fn load_session(ctx: &CommandContext) -> Option<SessionDetail> {
    match ctx.state.db.get_session(&ctx.session_id).await {
        Ok(detail) => detail,
        Err(err) => {
            tracing::warn!(session_id = %ctx.session_id, error = %err, "session load failed for info command");
            None
        }
    }
}

/// 旧 `Usage` record 的 `toString()` 形状——`/status` 的「Token 用量」行直接
/// 拼接 record，Java 编译器生成的形状为
/// `Usage[c1=v1, c2=v2, ...]`（组件序即 record 声明序）。
fn render_usage(usage: &Usage) -> String {
    format!(
        "Usage[inputTokens={input}, outputTokens={output}, \
         cacheReadInputTokens={cache_read}, cacheCreationInputTokens={cache_create}]",
        input = usage.input_tokens,
        output = usage.output_tokens,
        cache_read = usage.cache_read_input_tokens,
        cache_create = usage.cache_creation_input_tokens
    )
}

#[cfg(test)]
mod tests {
    use zk_protocol::Usage;

    use super::{render_cost, render_usage};
    use crate::command::traits::CommandResult;
    use crate::command::{CommandContext, CommandRegistry};
    use crate::state::AppState;

    async fn run(name: &str, session_id: &str, state: AppState) -> CommandResult {
        let ctx = CommandContext::of(session_id, "/tmp/zk-info", "kimi-k3", state);
        let registry = CommandRegistry::with_builtin_commands();
        let command = registry.find_command(name).expect("registered");
        command.execute("", &ctx).await
    }

    #[test]
    fn cost_labels_do_not_present_unknown_or_unavailable_as_zero() {
        assert_eq!(render_cost(0.0, "known"), "$0.0000");
        assert_eq!(render_cost(0.0, "unknown"), "费用未知（不完整）");
        assert_eq!(
            render_cost(0.0, "unavailable"),
            "费用未确认（计价状态读取失败）"
        );
    }

    /// `/cost` 全零态的六行逐字（`$0.0000` 四位小数）。
    #[tokio::test]
    async fn cost_renders_the_legacy_summary_block() {
        let CommandResult::Text(text) = run("cost", "s-1", AppState::for_tests()).await else {
            panic!("/cost must be text");
        };
        assert_eq!(
            text,
            "Session Cost Summary:\n\n\
             \x20 Total Cost:     $0.0000\n\
             \x20 Session Cost:   $0.0000\n\
             \x20 Input Tokens:   0\n\
             \x20 Output Tokens:  0\n\
             \x20 Cache Read:     0\n\
             \x20 Cache Create:   0\n"
        );
    }

    #[tokio::test]
    async fn cost_reads_recorded_physical_model_price() {
        let state = AppState::for_tests();
        state
            .db
            .create_session_with_id("s-1", "primary", "/tmp")
            .await
            .unwrap();
        state
            .db
            .start_run("r", "s-1", None, Some("query"), "primary")
            .await
            .unwrap();
        state
            .db
            .start_llm_call(&zk_db::NewLlmCall {
                call_id: "physical".into(),
                task_id: "r".into(),
                run_id: "r".into(),
                provider: "fixture".into(),
                model: "fallback".into(),
                route: None,
                provider_request_id: None,
            })
            .await
            .unwrap();
        state
            .db
            .finish_llm_call(
                "physical",
                "completed",
                &zk_db::LlmUsageCompletion {
                    input_tokens: Some(1),
                    output_tokens: Some(2),
                    cache_read_tokens: Some(0),
                    cache_create_tokens: Some(0),
                    cost_nanos_usd: Some(3_000_000_000),
                    usage_complete: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let CommandResult::Text(text) = run("cost", "s-1", state).await else {
            panic!("/cost must be text");
        };
        assert!(
            text.contains("  Session Cost:   $3.0000\n"),
            "unexpected output: {text}"
        );
        assert!(
            text.contains("  Total Cost:     $3.0000\n"),
            "unexpected output: {text}"
        );
    }

    /// `/session` 五行逐字；`Turns` 取 user 消息条数，会话缺失时两计数为 0。
    #[tokio::test]
    async fn session_renders_the_legacy_information_block() {
        let CommandResult::Text(text) = run("session", "s-1", AppState::for_tests()).await else {
            panic!("/session must be text");
        };
        assert_eq!(
            text,
            "Session Information:\n\n\
             \x20 ID:        s-1\n\
             \x20 Model:     kimi-k3\n\
             \x20 Directory: /tmp/zk-info\n\
             \x20 Turns:     0\n\
             \x20 Messages:  0\n"
        );
    }

    /// `/status` 会话缺失分支：单行「未找到」（旧 else 分支）。
    #[tokio::test]
    async fn status_reports_a_missing_session() {
        let CommandResult::Text(text) = run("status", "ghost", AppState::for_tests()).await else {
            panic!("/status must be text");
        };
        assert_eq!(
            text,
            "## 系统状态\n\n- 会话 ID: ghost\n- 会话状态: 未找到\n"
        );
    }

    /// `/status` 会话存在分支：四项取落库事实（目录/模型为库内原值）。
    #[tokio::test]
    async fn status_reports_persisted_session_facts() {
        let state = AppState::for_tests();
        let session = state
            .db
            .create_session("kimi-k9", "/tmp/zk-status")
            .await
            .expect("session created");
        let CommandResult::Text(text) = run("status", &session.id, state).await else {
            panic!("/status must be text");
        };
        assert!(text.contains("- 消息数: 0\n"), "unexpected: {text}");
        assert!(
            text.contains(
                "- Token 用量: Usage[inputTokens=0, outputTokens=0, cacheReadInputTokens=0, cacheCreationInputTokens=0]\n"
            ),
            "unexpected: {text}"
        );
        assert!(
            text.contains("- 工作目录: /tmp/zk-status\n"),
            "unexpected: {text}"
        );
        assert!(text.contains("- 当前模型: kimi-k9\n"), "unexpected: {text}");
    }

    /// `Usage` 渲染形状即 Java record `toString()`（组件名与声明序逐字）。
    #[test]
    fn usage_rendering_matches_the_java_record_to_string() {
        let usage = Usage {
            input_tokens: 1,
            output_tokens: 2,
            cache_read_input_tokens: 3,
            cache_creation_input_tokens: 4,
            ..Usage::default()
        };
        assert_eq!(
            render_usage(&usage),
            "Usage[inputTokens=1, outputTokens=2, cacheReadInputTokens=3, cacheCreationInputTokens=4]"
        );
    }
}
