//! `/browser-snapshot`——浏览器语义快照（旧 `BrowserSnapshotCommand.java`）。
//!
//! 类型 `LOCAL`：通过 Python 侧车截取当前浏览器页面，并追加到持久化
//! Browser Replay 时间线。

use futures::future::BoxFuture;
use serde_json::json;

use crate::command::context::CommandContext;
use crate::command::traits::{Command, CommandResult, CommandType};
use crate::python::client::Correlation;
use crate::python::tools::{BROWSER_AUTOMATION, PythonEnvelope};

/// `/browser-snapshot` 命令。
pub(super) struct BrowserSnapshotCommand;

/// Only standalone options at CSS token boundaries are command arguments.
/// Do not re-tokenize attributes, quoted text or escaped whitespace.
fn selector_from_args(args: &str) -> Option<String> {
    let mut selector = String::new();
    let mut quote = None;
    let mut escaped = false;
    let mut depth = 0usize;
    let mut start = 0;
    for (idx, ch) in args.char_indices().chain([(args.len(), ' ')]) {
        if escaped {
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if quote == Some(ch) {
            quote = None;
        } else if quote.is_none() {
            match ch {
                '"' | '\'' => quote = Some(ch),
                '(' | '[' => depth += 1,
                ')' | ']' => depth = depth.saturating_sub(1),
                c if depth == 0 && c.is_whitespace() => {
                    let token = &args[start..idx];
                    if !token.eq_ignore_ascii_case("no-screenshot")
                        && !token.eq_ignore_ascii_case("--no-screenshot")
                    {
                        selector.push_str(token);
                        selector.push(c);
                    }
                    start = idx + c.len_utf8();
                }
                _ => {}
            }
        }
    }
    // Preserve malformed selectors for the browser to reject, never silently
    // widen the request to a whole-page snapshot.
    if start < args.len() {
        selector.push_str(&args[start..]);
    }
    let selector = selector.trim();
    (!selector.is_empty()).then(|| selector.to_owned())
}

fn snapshot_request(session: &str, args: &str) -> serde_json::Value {
    json!({
        "session_id": crate::python::tools::session_browser_id(session, "default"),
        "selector": selector_from_args(args),
        "interesting_only": true,
        "include_screenshot": false,
        "strict_session": true,
    })
}

impl Command for BrowserSnapshotCommand {
    fn name(&self) -> &'static str {
        "browser-snapshot"
    }

    fn aliases(&self) -> &'static [&'static str] {
        &["snapshot", "snap"]
    }

    fn description(&self) -> &'static str {
        "保存当前浏览器语义快照（不截图），可指定 CSS 选择器"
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
            match ctx.state.db.session_retention(&ctx.session_id).await {
                Ok(zk_db::content::ContentRetention::Persistent) => {}
                Ok(zk_db::content::ContentRetention::Ephemeral) => {
                    return CommandResult::error(
                        "EPHEMERAL_OPERATION_UNSUPPORTED: Use the Run-owned WebBrowser tool for temporary browser evidence",
                    );
                }
                Err(_) => {
                    return CommandResult::error(
                        "BROWSER_SESSION_UNAVAILABLE: Session retention could not be confirmed",
                    );
                }
            }
            let response: Option<PythonEnvelope> = ctx
                .state
                .python
                .call_if_available(
                    BROWSER_AUTOMATION,
                    "/api/browser/snapshot-semantic",
                    &snapshot_request(&ctx.session_id, args),
                    &Correlation::for_session(Some(&ctx.session_id)),
                )
                .await;
            let Some(response) = response else {
                return CommandResult::error(
                    "BROWSER_AUTOMATION_UNAVAILABLE: Browser semantic snapshot unavailable",
                );
            };
            if !response.success {
                return CommandResult::error(format!(
                    "{}: {}",
                    response.code(),
                    response.message()
                ));
            }
            let data = response.data.unwrap_or(serde_json::Value::Null);
            match ctx
                .state
                .browser_replay
                .append_python_snapshot(&ctx.session_id, &data)
            {
                Ok(snapshot) => CommandResult::text(format!(
                    "Browser semantic snapshot captured ({}): {} interactive elements, {} nodes",
                    snapshot["captureStatus"].as_str().unwrap_or("unknown"),
                    snapshot["interactive"].as_array().map_or(0, Vec::len),
                    snapshot["nodeCount"].as_u64().unwrap_or(0)
                )),
                Err(error) => {
                    tracing::error!(
                        error_type = ?error.kind(),
                        "browser snapshot command persistence failed"
                    );
                    CommandResult::error(
                        "BROWSER_REPLAY_PERSIST_FAILED: Browser snapshot could not be persisted",
                    )
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::command::traits::CommandResult;
    use crate::command::{CommandContext, CommandRegistry};
    use crate::state::AppState;

    #[tokio::test]
    async fn returns_unavailable_message() {
        let state = AppState::for_tests();
        let session = state.db.create_session("kimi-k3", "/tmp").await.unwrap();
        let ctx = CommandContext::of(&session.id, "/tmp", "kimi-k3", state);
        let registry = CommandRegistry::with_builtin_commands();
        let command = registry
            .find_command("browser-snapshot")
            .expect("registered");
        let result = command.execute("", &ctx).await;
        match result {
            CommandResult::Error(text) => {
                assert!(text.contains("unavailable"), "unexpected: {text}");
            }
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn aliases_resolve_to_the_same_local_command() {
        let registry = CommandRegistry::with_builtin_commands();
        for name in ["snapshot", "snap"] {
            let aliased = registry.find_command(name).expect("alias registered");
            assert_eq!(aliased.name(), "browser-snapshot");
        }
    }

    #[test]
    fn legacy_flags_keep_selector_scope_and_never_enable_screenshots() {
        let css = r#"main > a[title="起点  --no-screenshot  \"A\""][lang='zh CN']"#;
        for args in [
            css.to_string(),
            format!("{css} --No-Screenshot"),
            format!("no-screenshot {css} --NO-SCREENSHOT"),
        ] {
            let body = super::snapshot_request("s1", &args);
            assert_eq!(body["selector"], css);
            assert_eq!(body["include_screenshot"], false);
            assert_eq!(body["strict_session"], true);
            assert_eq!(
                body["session_id"],
                crate::python::tools::session_browser_id("s1", "default")
            );
        }
        for args in ["", " NO-SCREENSHOT ", "--no-screenshot"] {
            let body = super::snapshot_request("s1", args);
            assert!(body["selector"].is_null());
            assert_eq!(body["include_screenshot"], false);
        }
        for args in [
            r".link\ no-screenshot",
            "[data-attr = no-screenshot ]",
            ":is( no-screenshot )",
            "a[title='unterminated --no-screenshot",
            ".no-screenshot",
        ] {
            assert_eq!(super::selector_from_args(args).as_deref(), Some(args));
        }
    }
}
