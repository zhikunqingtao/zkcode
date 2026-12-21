//! `Edit` 工具——精确字符串替换（唯一性校验 + 5 策略容错匹配 + CAS 原子写）。
//!
//! 逐字对照旧 `tool/impl/FileEditTool.java`（只读权威规格）：工具名 `Edit`、
//! 入参 `file_path` / `old_string` / `new_string` / `replace_all`、`1GB` 编辑
//! 上限、读前置门禁（`FILE_READ_REQUIRED` / `FILE_READ_STATE_STALE`）、
//! 「匹配数 > 1 且未开 `replace_all` 即拒」的唯一性校验、写前 SHA-256 冲突
//! 检测（Conflict-Abort）、经 [`crate::atomic`] 的 CAS 原子写、post-commit
//! 快照 + unified diff（3 行上下文）与 8 项结果元数据。
//!
//! 差异（留痕 docs/compatibility.md §9）：
//!
//! - 旧 `PathSecurityService.inspectAuthorizedExecutionWritePermission` 前置
//!   拒绝（`FILE_WRITE_PATH_DENIED`）未移植——路径准入由 2.5 的
//!   `ToolExecutionGateway` 在工具**之前**承担；同理 `outsideAuthorized` 分支
//!   与其 `OUTSIDE_AUTHORIZED_RESOURCE` 历史错误码不产生。
//! - 旧 `KeyFileTracker.trackFileReference` finally 埋点未移植（本系统尚无
//!   等价的关键文件追踪面）。
//! - 旧 `FileVersionTracker` 的进程级版本表未移植：`checkBeforeWrite` 在
//!   `FileEditTool` 内的调用序恒为「`recordRead`（写入本次读到的 hash，
//!   `lastEditor = null`）→ `checkBeforeWrite(expectedHash)`」，等价于
//!   「重读磁盘并与刚读到的内容比对」，故本实现自包含还原该语义；也因此
//!   `"\nLast editor: …"` 尾行在旧实现中恒不出现，本实现不产出该行。
//! - Existing-file empty matches are rejected before edits; creating an absent file
//!   with an empty `old_string` remains supported. UI diff previews are bounded.
//! - 容错匹配策略 2 的「归一化后反查原文子串」旧实现按 UTF-16 code unit
//!   取下标，本实现按 Unicode 标量取下标（弯引号均为 BMP 字符，两者对 BMP
//!   文本完全一致；仅当正文含星光平面字符时下标口径不同）。

use std::sync::Arc;

use futures::future::BoxFuture;
use serde_json::json;
use similar::TextDiff;

use crate::atomic::{
    ExpectedOldState, WriteOutcome, sha256_hex, write_checked_authorized,
    write_checked_bytes_authorized,
};
use crate::file_state::{self, session_key};
use crate::input::{bool_or, failure, required_str, required_str_allow_empty, resolve_path};
use crate::snapshot::{MAX_SNAPSHOT_BYTES, SnapshotRequest, SnapshotSink};
use crate::tool::{FileArtifactReceipt, Tool, ToolContext, ToolOutput};

/// Bound only the display preview; the applied edit and full metadata stay complete.
fn diff_preview(diff: &str) -> (&str, bool) {
    let mut end = 0;
    for line in diff.split_inclusive('\n').take(500) {
        if end + line.len() > 64 * 1024 {
            break;
        }
        end += line.len();
    }
    (&diff[..end], end < diff.len())
}

/// 可编辑文件大小上限（旧 `MAX_EDIT_FILE_SIZE = 1024L * 1024 * 1024`）。
pub const MAX_EDIT_FILE_BYTES: u64 = 1024 * 1024 * 1024;

/// unified diff 上下文行数（旧 `generateUnifiedDiff(…, 3)`）。
const DIFF_CONTEXT_RADIUS: usize = 3;

/// 快照 operation 列写入值（旧调用点逐字传 `"edit"`）。
const SNAPSHOT_OPERATION: &str = "edit";

/// 匹配未命中时的多行提示（旧文案逐字，含策略链与三条建议）。
const MATCH_NOT_FOUND_HINT: &str = "\
Attempted strategies: exact → quote-normalization → trailing-whitespace → newline-normalization → tab/space-normalization
Suggestions:
  1. Use Read tool to re-read the file and verify the content
  2. Ensure old_string matches exactly (including whitespace/indentation)
  3. Try a smaller, more unique substring";

/// 定点编辑工具（名 `Edit`）。
#[derive(Clone, Default)]
pub struct EditFileTool {
    /// post-commit 快照出口；`None` = 不落快照（单测 / 无会话上下文场景）。
    sink: Option<Arc<dyn SnapshotSink>>,
}

impl std::fmt::Debug for EditFileTool {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EditFileTool")
            .field("snapshot_sink", &self.sink.is_some())
            .finish()
    }
}

impl EditFileTool {
    /// 装配（无快照出口）。
    #[must_use]
    pub fn new() -> Self {
        Self { sink: None }
    }

    /// 装配并注入快照出口（组合根提供 zk-db 实现）。
    #[must_use]
    pub fn with_snapshot_sink(sink: Arc<dyn SnapshotSink>) -> Self {
        Self { sink: Some(sink) }
    }
}

impl Tool for EditFileTool {
    fn name(&self) -> &'static str {
        "Edit"
    }

    fn description(&self) -> &'static str {
        "Make a targeted edit to a file by replacing a specific string with a new string. \
         Read the entire file first, starting at line 1 and using each nextOffset. \
         Read it again after every edit. Omit the line numbers and tab prefixes from Read."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {
                "file_path": { "type": "string", "description": "Absolute path to the file" },
                "old_string": { "type": "string", "description": "The string to replace" },
                "new_string": { "type": "string", "description": "The replacement string" },
                "replace_all": {
                    "type": "boolean",
                    "description": "Replace all occurrences (default false)"
                }
            },
            "required": ["file_path", "old_string", "new_string"]
        })
    }

    /// 自报路径入参（旧 `FileEditTool.java:122-124`）。
    fn path_of(&self, input: &serde_json::Value) -> Option<String> {
        input
            .get("file_path")
            .and_then(serde_json::Value::as_str)
            .map(std::borrow::ToOwned::to_owned)
    }

    fn execute(&self, input: serde_json::Value, ctx: ToolContext) -> BoxFuture<'_, ToolOutput> {
        Box::pin(async move { self.run(input, ctx).await })
    }
}

impl EditFileTool {
    /// 执行主体（取参 → 基础校验 → 读前置门禁 → 新建 / 编辑分派）。
    async fn run(&self, input: serde_json::Value, ctx: ToolContext) -> ToolOutput {
        // 取参序与旧实现一致：old_string / new_string / replace_all 先取，
        // 缺失即以校验失败短路（旧 `getString` 抛 `ToolInputValidationException`）。
        let old_string = match required_str_allow_empty(&input, "old_string") {
            Ok(value) => value,
            Err(output) => return output,
        };
        let new_string = match required_str_allow_empty(&input, "new_string") {
            Ok(value) => value,
            Err(output) => return output,
        };
        let replace_all = bool_or(&input, "replace_all", false);
        let raw_path = match required_str(&input, "file_path") {
            Ok(value) => value,
            Err(output) => return output,
        };
        let path = resolve_path(raw_path, &ctx);
        let file_path = path.display().to_string();

        if old_string == new_string {
            return failure(
                "FILE_EDIT_NO_CHANGE",
                "old_string and new_string are identical. No changes to make.",
            );
        }

        let session = session_key(ctx.session_id());
        let metadata = match tokio::fs::symlink_metadata(&path).await {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return failure(
                    "FILE_EDIT_SYMLINK_FORBIDDEN",
                    format!("refusing to edit symbolic link: {file_path}"),
                );
            }
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if old_string.is_empty() {
                    return create_file(
                        &path,
                        &file_path,
                        new_string,
                        session,
                        ctx.authorized_write_path(),
                    )
                    .await;
                }
                return failure(
                    "FILE_NOT_FOUND",
                    format!("File does not exist: {file_path}"),
                );
            }
            Err(error) => {
                return failure("FILE_EDIT_IO_FAILED", format!("{file_path}: {error}"));
            }
        };
        if metadata.is_dir() {
            return failure("FILE_NOT_FOUND", format!("{file_path} is a directory"));
        }

        if old_string.is_empty() {
            return failure(
                "FILE_EDIT_EMPTY_MATCH",
                "old_string must not be empty for an existing file; use Write for an empty file.",
            );
        }

        // Every overwrite is authorized by the digest emitted by a complete
        // physical Read. The digest, not only mtime, survives same-tick races.
        let store = file_state::global();
        let Some(expected_hash) = store.read_hash(session, &file_path) else {
            return failure("FILE_READ_REQUIRED", "请先使用 Read 工具完整读取文件内容");
        };
        if store.is_stale(session, &file_path) {
            return failure("FILE_READ_STATE_STALE", "文件已被外部修改，请重新 Read");
        }
        self.apply_edit(EditRequest {
            path: &path,
            file_path: &file_path,
            old_string,
            new_string,
            replace_all,
            expected_hash: &expected_hash,
            session,
            ctx: &ctx,
        })
        .await
    }

    /// 已存在文件的编辑主体（读 → 匹配 → 唯一性 → 冲突检测 → 原子写 → 记账）。
    async fn apply_edit(&self, request: EditRequest<'_>) -> ToolOutput {
        let EditRequest {
            path,
            file_path,
            old_string,
            new_string,
            replace_all,
            expected_hash,
            session,
            ctx,
        } = request;
        let format = file_state::global().read_text_format(session, file_path);
        let (file_content, original_bytes) =
            match read_edit_target(path, expected_hash, format).await {
                Ok(content) => content,
                Err(output) => return output,
            };

        let (new_content, match_count) = match replacement_text(
            file_path,
            &file_content,
            old_string,
            new_string,
            replace_all,
        ) {
            Ok(replacement) => replacement,
            Err(output) => return output,
        };

        if let Err(output) = check_edit_version(path, expected_hash).await {
            return output;
        }

        let new_bytes = match format.encode(&new_content) {
            Ok(bytes) => bytes,
            Err(code) => {
                return failure(
                    code,
                    "New text cannot be represented in the file's observed encoding",
                );
            }
        };
        let outcome = write_checked_bytes_authorized(
            path,
            &new_bytes,
            &ExpectedOldState::sha256(expected_hash),
            ctx.authorized_write_path(),
        )
        .await;
        if !outcome.success {
            return write_failure(&outcome);
        }

        let (history_recorded, history_error) = self
            .capture(
                ctx,
                file_path,
                &file_content,
                (format != crate::text_encoding::TextFormat::default())
                    .then_some(original_bytes.as_slice()),
            )
            .await;
        file_state::global().mark_modified(session, file_path);
        let diff = unified_diff(file_path, &file_content, &new_content);
        let artifact = FileArtifactReceipt::capture(
            path,
            "modified",
            outcome.new_hash.as_deref(),
            new_bytes.len(),
            history_recorded,
        )
        .await;
        if artifact.is_none() {
            tracing::error!(
                tool = "Edit",
                code = "FILE_ARTIFACT_RECEIPT_UNAVAILABLE",
                "applied file operation could not produce an artifact receipt"
            );
        }
        let (display_diff, truncated) = diff_preview(&diff);
        let mut output = ToolOutput::ok(format!("Edited: {file_path}"));
        output.metadata = Some(json!({
            "diff": diff,
            "structuredResult": {
                "schema": "edit-diff/v1",
                "type": "update",
                "filePath": file_path,
                "diff": display_diff,
                "truncated": truncated,
                "sealedHash": outcome.new_hash,
                "historyRecorded": history_recorded,
                "historyErrorCode": history_error,
                "postCommitErrorCode": "",
                "matchCount": if replace_all { match_count } else { 1 },
                "artifact": artifact,
            }
        }));
        output
    }

    /// post-commit 快照（旧 `trackAppliedEdit(filePath, fileContent, …, "edit")`
    /// 的错误码逐条对齐：无旧内容 / 超 10 MiB → `HISTORY_SNAPSHOT_NOT_APPLICABLE`，
    /// 落库异常 → `HISTORY_SNAPSHOT_PERSIST_FAILED`）。
    async fn capture(
        &self,
        ctx: &ToolContext,
        path: &str,
        original: &str,
        original_bytes: Option<&[u8]>,
    ) -> (bool, &'static str) {
        let (Some(sink), Some(session_id)) = (self.sink.as_ref(), ctx.session_id()) else {
            return (false, "HISTORY_SNAPSHOT_NOT_APPLICABLE");
        };
        if original.len() > MAX_SNAPSHOT_BYTES
            || original_bytes.is_some_and(|bytes| bytes.len() > MAX_SNAPSHOT_BYTES)
        {
            tracing::warn!(
                tool = "Edit",
                code = "HISTORY_SNAPSHOT_TOO_LARGE",
                bytes = original.len(),
                "snapshot skipped"
            );
            return (false, "HISTORY_SNAPSHOT_NOT_APPLICABLE");
        }
        let request = SnapshotRequest {
            session_id: session_id.to_owned(),
            message_id: ctx.snapshot_message_id(),
            file_path: path.to_owned(),
            content: original.to_owned(),
            original_bytes: original_bytes.map(<[u8]>::to_vec),
            operation: SNAPSHOT_OPERATION.to_owned(),
        };
        if sink.capture(request).await.is_ok() {
            (true, "")
        } else {
            tracing::warn!(
                tool = "Edit",
                code = "HISTORY_SNAPSHOT_PERSIST_FAILED",
                "snapshot persist failed"
            );
            (false, "HISTORY_SNAPSHOT_PERSIST_FAILED")
        }
    }
}

/// [`EditFileTool::apply_edit`] 的入参束（规避过长参数表 lint）。
struct EditRequest<'a> {
    /// 解析后的目标路径。
    path: &'a std::path::Path,
    /// 目标路径的展示串（元数据 / 台账 key）。
    file_path: &'a str,
    /// 待替换串。
    old_string: &'a str,
    /// 替换串。
    new_string: &'a str,
    /// 是否全量替换。
    replace_all: bool,
    /// Digest from the caller's last complete physical Read.
    expected_hash: &'a str,
    /// 台账分桶 key。
    session: &'a str,
    /// 执行上下文。
    ctx: &'a ToolContext,
}

/// Read an existing edit target and prove it still matches the caller's last
/// complete physical `Read` before any replacement work is attempted.
async fn read_edit_target(
    path: &std::path::Path,
    expected_hash: &str,
    format: crate::text_encoding::TextFormat,
) -> Result<(String, Vec<u8>), ToolOutput> {
    match tokio::fs::metadata(path).await {
        Ok(metadata) if metadata.len() > MAX_EDIT_FILE_BYTES => {
            return Err(failure(
                "FILE_EDIT_SIZE_LIMIT",
                "File too large (>1GB). Cannot edit.",
            ));
        }
        Ok(_) => {}
        Err(error) => {
            return Err(failure(
                "FILE_EDIT_IO_FAILED",
                format!("Failed to edit file: {error}"),
            ));
        }
    }
    let file_content = tokio::fs::read(path).await.map_or_else(
        |error| {
            Err(failure(
                "FILE_EDIT_IO_FAILED",
                format!("Failed to edit file: {error}"),
            ))
        },
        Ok,
    )?;
    if file_content.len() as u64 > MAX_EDIT_FILE_BYTES {
        return Err(failure("FILE_TOO_LARGE", "File grew beyond the edit limit"));
    }
    let current_hash = sha256_hex(&file_content);
    if current_hash != expected_hash {
        return Err(failure(
            "FILE_VERSION_CONFLICT",
            format!(
                "文件自上次完整 Read 后已被修改，请重新读取文件后再编辑。\n\
                 Expected hash: {expected_hash}\n\
                 Current hash: {current_hash}"
            ),
        ));
    }
    let decoded = crate::text_encoding::decode(&file_content, Some(format.encoding.name()))
        .map_err(|code| failure(code, "Existing file cannot be decoded without loss"))?;
    if !decoded.reversible || decoded.format != format {
        return Err(failure(
            "FILE_ENCODING_NOT_REVERSIBLE",
            "Re-read using the actual file encoding before editing",
        ));
    }
    Ok((decoded.text, file_content))
}

/// 「文件不存在 + `old_string` 为空」→ 新建文件（旧 `ExpectedOldState.absent()`）。
async fn create_file(
    path: &std::path::Path,
    file_path: &str,
    new_string: &str,
    session: &str,
    authorized_target: Option<&std::path::Path>,
) -> ToolOutput {
    let outcome = write_checked_authorized(
        path,
        new_string,
        &ExpectedOldState::Absent,
        authorized_target,
    )
    .await;
    if !outcome.success {
        return write_failure(&outcome);
    }
    file_state::global().mark_modified(session, file_path);
    let artifact = FileArtifactReceipt::capture(
        path,
        "created",
        outcome.new_hash.as_deref(),
        new_string.len(),
        false,
    )
    .await;
    if artifact.is_none() {
        tracing::error!(
            tool = "Edit",
            code = "FILE_ARTIFACT_RECEIPT_UNAVAILABLE",
            "applied file operation could not produce an artifact receipt"
        );
    }
    let mut output = ToolOutput::ok(format!("Created: {file_path}"));
    output.metadata = Some(json!({
        "structuredResult": {
            "type": "create",
            "filePath": file_path,
            "sealedHash": outcome.new_hash,
            "artifact": artifact,
            // 旧 `postCommitErrorCode` 仅在 markModified 抛异常时置
            // `POST_COMMIT_CACHE_UPDATE_FAILED`；Rust 侧台账更新不会失败。
            "postCommitErrorCode": "",
        }
    }));
    output
}

/// 原子写失败的统一出口（旧 `writeFailure`：`ATOMIC_WRITE_FAILED` +
/// `"原子写入失败: " + error`，元数据只带 `sealedHash`）。
fn write_failure(outcome: &WriteOutcome) -> ToolOutput {
    let reason = outcome.error.as_deref().unwrap_or_default();
    let mut output = failure("ATOMIC_WRITE_FAILED", format!("原子写入失败: {reason}"));
    output.metadata = Some(json!({
        "structuredResult": {
            "sealedHash": outcome.new_hash.clone().unwrap_or_default(),
        }
    }));
    output
}

/// 磁盘当前内容摘要；文件不存在或读失败 → `None`（旧
/// `checkBeforeWrite` 在这两种情况下均判「无冲突」）。
async fn current_disk_hash(path: &std::path::Path) -> Option<String> {
    tokio::fs::read(path)
        .await
        .ok()
        .map(|bytes| sha256_hex(&bytes))
}

/// unified diff（旧 `UnifiedDiffUtils.generateUnifiedDiff(filePath, filePath,
/// originalLines, patch, 3)` + `String.join("\n", …)`：两侧文件名同为目标
/// 路径、3 行上下文、无尾随换行）。
fn unified_diff(file_path: &str, original: &str, updated: &str) -> String {
    // 旧实现按 `split("\n", -1)` 切行（保留尾部空串），故用 `from_slices`
    // 而非 `from_lines`（后者保留 "\n" 结尾并触发 missing-newline 提示）。
    let original_lines: Vec<&str> = original.split('\n').collect();
    let updated_lines: Vec<&str> = updated.split('\n').collect();
    let diff = TextDiff::from_slices(&original_lines, &updated_lines);
    let mut formatter = diff.unified_diff();
    let rendered = formatter
        .context_radius(DIFF_CONTEXT_RADIUS)
        .missing_newline_hint(false)
        .header(file_path, file_path)
        .to_string();
    rendered
        .strip_suffix('\n')
        .map_or(rendered.clone(), std::borrow::ToOwned::to_owned)
}

/// 非重叠匹配计数（旧 `countMatches` 的 `idx += search.length()` 步进语义）。
fn count_matches(text: &str, search: &str) -> usize {
    if search.is_empty() {
        // 空串在每个字符边界各匹配一次（旧实现此处死循环，见模块文档）。
        return text.chars().count() + 1;
    }
    text.matches(search).count()
}

/// 5 策略容错匹配（旧 `findActualString`：精确 → 引号归一化 → 行尾空白
/// 归一化 → 换行符归一化 → Tab/空格归一化），命中即返回**原文中的**子串。
fn find_actual_string(file_content: &str, search: &str) -> Option<String> {
    // 策略 1：精确匹配。
    if file_content.contains(search) {
        return Some(search.to_owned());
    }

    // 策略 2：引号归一化——先归一化 search，再「归一化正文后反查原文子串」。
    let normalized_search = normalize_quotes(search);
    if normalized_search != search && file_content.contains(&normalized_search) {
        return Some(normalized_search);
    }
    let normalized_file = normalize_quotes(file_content);
    if let Some(byte_index) = normalized_file.find(&normalized_search) {
        // 归一化保字符数不变，故字符下标在原文与归一化文本间一一对应。
        let char_index = normalized_file[..byte_index].chars().count();
        let candidate: String = file_content
            .chars()
            .skip(char_index)
            .take(search.chars().count())
            .collect();
        if file_content.contains(&candidate) {
            return Some(candidate);
        }
    }

    // 策略 3：行尾空白归一化——逐行滑窗比对去尾空白后的行。
    if let Some(candidate) = match_trailing_whitespace(file_content, search) {
        return Some(candidate);
    }

    // 策略 4：换行符归一化。
    let lf_search = search.replace("\r\n", "\n");
    if lf_search != search && file_content.contains(&lf_search) {
        return Some(lf_search);
    }

    // 策略 5：Tab/空格双向归一化。
    let spacified = search.replace('\t', "    ");
    if spacified != search && file_content.contains(&spacified) {
        return Some(spacified);
    }
    let tabbed = search.replace("    ", "\t");
    if tabbed != search && file_content.contains(&tabbed) {
        return Some(tabbed);
    }
    None
}

/// 策略 3 的滑窗匹配（旧实现逐行 `replaceAll("\\s+$", "")` 后比对，命中则
/// 用**原文行**拼回候选串）。
fn match_trailing_whitespace(file_content: &str, search: &str) -> Option<String> {
    let trimmed_search = trim_trailing_whitespace(search);
    if trimmed_search == search {
        return None;
    }
    let file_lines: Vec<&str> = file_content.split('\n').collect();
    let search_lines: Vec<&str> = trimmed_search.split('\n').collect();
    let last_start = file_lines.len().checked_sub(search_lines.len())?;
    for start in 0..=last_start {
        let matched = search_lines
            .iter()
            .enumerate()
            .all(|(offset, expected)| trim_line_end(file_lines[start + offset]) == *expected);
        if matched {
            let end = start + search_lines.len();
            let mut candidate = file_lines[start..end].join("\n");
            // split('\n') keeps the CR of the next line break in the last
            // segment. Leave that CRLF intact outside the replacement.
            if end < file_lines.len() && candidate.ends_with('\r') && !search.ends_with('\r') {
                candidate.pop();
            }
            return Some(candidate);
        }
    }
    None
}

/// 逐行去尾空白（旧 `trimTrailingWhitespace`）。
fn trim_trailing_whitespace(text: &str) -> String {
    text.split('\n')
        .map(trim_line_end)
        .collect::<Vec<_>>()
        .join("\n")
}

/// 去行尾空白（字符集与 Java 正则 `\s` 一致：空格 / 制表 / 换行 / 垂直制表 /
/// 换页 / 回车）。
fn trim_line_end(line: &str) -> &str {
    line.trim_end_matches([' ', '\t', '\n', '\u{0B}', '\u{0C}', '\r'])
}

/// 弯引号 → ASCII 引号（旧 `normalizeQuotes`，逐字符替换保字符数）。
fn normalize_quotes(text: &str) -> String {
    text.chars()
        .map(|ch| match ch {
            '\u{201C}' | '\u{201D}' => '"',
            '\u{2018}' | '\u{2019}' => '\'',
            other => other,
        })
        .collect()
}

/// Recheck after matching, before the atomic writer performs its final CAS.
async fn check_edit_version(path: &std::path::Path, expected_hash: &str) -> Result<(), ToolOutput> {
    if let Some(current_hash) = current_disk_hash(path).await
        && current_hash != expected_hash
    {
        return Err(failure(
            "FILE_CONFLICT",
            format!(
                "文件自上次读取后已被修改，请重新读取文件后再编辑。\nExpected hash: {expected_hash}\nCurrent hash: {current_hash}"
            ),
        ));
    }
    Ok(())
}

fn replacement_text(
    file_path: &str,
    content: &str,
    old: &str,
    new: &str,
    replace_all: bool,
) -> Result<(String, usize), ToolOutput> {
    // Read renders CRLF as LF. Translate its plain-LF snippets back only for
    // uniform CRLF files; leave explicit carriage returns and mixed files alone.
    let (old_crlf, new_crlf);
    let (old, new) = if (old.contains('\n') || new.contains('\n'))
        && !old.contains('\r')
        && content.contains("\r\n")
        && content
            .match_indices('\n')
            .all(|(at, _)| content[..at].ends_with('\r'))
    {
        old_crlf = old.replace('\n', "\r\n");
        let replacement = if new.contains('\r') {
            new
        } else {
            new_crlf = new.replace('\n', "\r\n");
            &new_crlf
        };
        (old_crlf.as_str(), replacement)
    } else {
        (old, new)
    };
    let actual = find_actual_string(content, old).ok_or_else(|| failure("FILE_EDIT_MATCH_NOT_FOUND", format!("No match found for the specified old_string in {file_path}.\n{MATCH_NOT_FOUND_HINT}")))?;
    if actual.is_empty() {
        return Err(failure(
            "FILE_EDIT_EMPTY_MATCH",
            "old_string resolved to an empty match after normalization; re-read the file.",
        ));
    }
    let count = count_matches(content, &actual);
    if count > 1 && !replace_all {
        return Err(failure(
            "FILE_EDIT_MATCH_AMBIGUOUS",
            format!(
                "Found {count} matches. Set replace_all=true or provide more context to uniquely identify."
            ),
        ));
    }
    // Quote, whitespace or newline matching can resolve distinct arguments
    // to the exact bytes already on disk. Do not publish a fictitious edit.
    if actual == new {
        return Err(failure(
            "FILE_EDIT_NO_CHANGE",
            "The matched text already equals new_string after normalization.",
        ));
    }
    let next = if replace_all {
        content.replace(&actual, new)
    } else {
        content.replacen(actual.as_str(), new, 1)
    };
    Ok((next, count))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    use super::*;

    /// 记录型快照出口。
    #[derive(Default)]
    struct RecordingSink {
        seen: Mutex<Vec<SnapshotRequest>>,
    }

    impl SnapshotSink for RecordingSink {
        fn capture(&self, request: SnapshotRequest) -> BoxFuture<'_, Result<(), String>> {
            self.seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(request);
            Box::pin(futures::future::ready(Ok(())))
        }
    }

    fn ctx(session: &str) -> ToolContext {
        let (tx, _rx) = mpsc::unbounded_channel();
        ToolContext::new(CancellationToken::new(), tx)
            .with_session_id(session)
            .with_tool_use_id("call-1")
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("zk-edit-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        std::fs::canonicalize(dir).expect("canonical temp dir")
    }

    /// 种一个文件并在台账登记「已读」（等价先跑一次 `Read`）。
    fn seed(tag: &str, name: &str, body: &str, session: &str) -> String {
        let path = temp_dir(tag).join(name);
        std::fs::write(&path, body).expect("seed");
        let display = path.display().to_string();
        file_state::global().mark_read(session, &display, body, None, None, false);
        display
    }

    #[test]
    fn display_diff_is_bounded_without_cutting_unicode_or_long_lines() {
        let diff = "中文変更\n".repeat(600);
        let (preview, truncated) = diff_preview(&diff);
        assert!(truncated);
        assert_eq!(preview.lines().count(), 500);
        let huge = "字".repeat(30_000);
        assert_eq!(diff_preview(&huge), ("", true));
    }

    #[tokio::test]
    async fn existing_file_empty_match_never_inserts_even_with_replace_all() {
        let session = "edit-empty-existing";
        let path = seed("empty-existing", "empty.txt", "", session);
        let output = EditFileTool::new()
            .execute(
                json!({"file_path":path,"old_string":"","new_string":"oops","replace_all":true}),
                ctx(session),
            )
            .await;
        assert!(output.content.starts_with("FILE_EDIT_EMPTY_MATCH"));
        assert_eq!(std::fs::read_to_string(path).unwrap(), "");
    }

    #[tokio::test]
    async fn replaces_unique_occurrence_and_reports_diff_and_emits_artifact_receipt() {
        let session = "edit-unique";
        let sink = Arc::new(RecordingSink::default());
        let tool = EditFileTool::with_snapshot_sink(Arc::clone(&sink) as Arc<dyn SnapshotSink>);
        let path = seed("unique", "a.txt", "alpha\nbeta\ngamma\n", session);
        let output = tool
            .execute(
                json!({ "file_path": path, "old_string": "beta", "new_string": "delta" }),
                ctx(session).with_authorized_write_path(path.clone()),
            )
            .await;
        assert!(!output.is_error, "{}", output.content);
        assert_eq!(output.content, format!("Edited: {path}"));
        assert_eq!(
            std::fs::read_to_string(&path).expect("read"),
            "alpha\ndelta\ngamma\n"
        );
        let receipt = output.file_artifact_receipt().expect("artifact receipt");
        assert_eq!(receipt.operation, "modified");
        assert_eq!(receipt.file_size, 18);
        assert_eq!(
            receipt.sealed_hash,
            crate::sha256_hex(b"alpha\ndelta\ngamma\n")
        );
        assert_eq!(
            std::path::PathBuf::from(receipt.canonical_path),
            std::fs::canonicalize(&path).expect("canonical path")
        );
        let structured = output.metadata.expect("metadata")["structuredResult"].clone();
        assert_eq!(structured["type"], "update");
        assert_eq!(structured["matchCount"], 1);
        assert_eq!(structured["historyRecorded"], true);
        assert_eq!(structured["historyErrorCode"], "");
        let diff = structured["diff"].as_str().expect("diff");
        assert!(
            diff.starts_with(&format!("--- {path}\n+++ {path}\n@@ ")),
            "{diff}"
        );
        assert!(diff.contains("-beta"), "{diff}");
        assert!(diff.contains("+delta"), "{diff}");
        assert!(!diff.ends_with('\n'), "diff 不带尾随换行");
        let seen = sink.seen.lock().expect("lock");
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].operation, "edit");
        assert_eq!(seen[0].content, "alpha\nbeta\ngamma\n");
        assert_eq!(seen[0].message_id.as_deref(), Some("call-1"));
    }

    #[tokio::test]
    async fn requires_read_before_edit() {
        let tool = EditFileTool::new();
        let path = temp_dir("no-read").join("b.txt");
        std::fs::write(&path, "body").expect("seed");
        let output = tool
            .execute(
                json!({
                    "file_path": path.display().to_string(),
                    "old_string": "body",
                    "new_string": "next",
                }),
                ctx("edit-no-read"),
            )
            .await;
        assert!(output.is_error);
        assert_eq!(
            output.content,
            "FILE_READ_REQUIRED: 请先使用 Read 工具完整读取文件内容"
        );
    }

    #[tokio::test]
    async fn detects_external_modification_as_stale() {
        let session = "edit-stale";
        let tool = EditFileTool::new();
        let path = seed("stale", "c.txt", "body", session);
        let future = std::time::SystemTime::now() + std::time::Duration::from_mins(2);
        std::fs::File::options()
            .write(true)
            .open(&path)
            .and_then(|file| file.set_modified(future))
            .expect("touch");
        let output = tool
            .execute(
                json!({ "file_path": path, "old_string": "body", "new_string": "next" }),
                ctx(session).with_authorized_write_path(path.clone()),
            )
            .await;
        assert_eq!(
            output.content,
            "FILE_READ_STATE_STALE: 文件已被外部修改，请重新 Read"
        );
    }

    #[tokio::test]
    async fn digest_cas_detects_mutation_even_when_mtime_does_not_advance() {
        let session = "edit-hash-race";
        let tool = EditFileTool::new();
        let path = seed("hash-race", "hash.txt", "body", session);
        std::fs::write(&path, "raced").expect("external mutation");
        std::fs::File::options()
            .write(true)
            .open(&path)
            .and_then(|file| file.set_modified(std::time::UNIX_EPOCH))
            .expect("hide mtime advance");
        let output = tool
            .execute(
                json!({ "file_path": path.clone(), "old_string": "raced", "new_string": "next" }),
                ctx(session).with_authorized_write_path(&path),
            )
            .await;
        assert!(output.content.starts_with("FILE_VERSION_CONFLICT:"));
        assert_eq!(std::fs::read_to_string(path).expect("read"), "raced");
    }

    #[tokio::test]
    async fn normalized_noop_does_not_emit_a_delivery_or_invalidate_the_read() {
        let session = "edit-normalized-noop";
        let sink = Arc::new(RecordingSink::default());
        let tool = EditFileTool::with_snapshot_sink(Arc::clone(&sink) as Arc<dyn SnapshotSink>);
        let body = "say \"hello\"\r\nend\r\n";
        let path = seed("normalized-noop", "a.txt", body, session);
        for (old, new) in [
            ("say “hello”", "say \"hello\""),
            ("say \"hello\"\nend", "say \"hello\"\r\nend"),
        ] {
            let output = tool
                .execute(
                    json!({"file_path": path, "old_string": old, "new_string": new}),
                    ctx(session).with_authorized_write_path(path.clone()),
                )
                .await;
            assert!(
                output.is_error && output.content.starts_with("FILE_EDIT_NO_CHANGE"),
                "{}",
                output.content
            );
            assert!(output.file_artifact_receipt().is_none());
            assert!(sink.seen.lock().unwrap().is_empty());
            assert_eq!(std::fs::read_to_string(&path).unwrap(), body);
        }
        let changed = tool
            .execute(
                json!({"file_path": path, "old_string": "hello", "new_string": "hi"}),
                ctx(session).with_authorized_write_path(path.clone()),
            )
            .await;
        assert!(!changed.is_error, "{}", changed.content);
        assert_eq!(sink.seen.lock().unwrap().len(), 1);
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            "say \"hi\"\r\nend\r\n"
        );
    }

    #[tokio::test]
    async fn rejects_identical_strings_and_missing_parameters() {
        let tool = EditFileTool::new();
        let identical = tool
            .execute(
                json!({ "file_path": "/tmp/x.txt", "old_string": "a", "new_string": "a" }),
                ctx("edit-identical"),
            )
            .await;
        assert_eq!(
            identical.content,
            "FILE_EDIT_NO_CHANGE: old_string and new_string are identical. No changes to make."
        );

        let missing = tool
            .execute(json!({ "file_path": "/tmp/x.txt" }), ctx("edit-missing"))
            .await;
        assert!(missing.content.starts_with("MISSING_PARAMETER: "));
    }

    #[tokio::test]
    async fn rejects_ambiguous_match_unless_replace_all() {
        let session = "edit-ambiguous";
        let tool = EditFileTool::new();
        let path = seed("ambiguous", "d.txt", "x\nx\n", session);
        let ambiguous = tool
            .execute(
                json!({ "file_path": path.clone(), "old_string": "x", "new_string": "y" }),
                ctx(session).with_authorized_write_path(path.clone()),
            )
            .await;
        assert_eq!(
            ambiguous.content,
            "FILE_EDIT_MATCH_AMBIGUOUS: Found 2 matches. \
             Set replace_all=true or provide more context to uniquely identify."
        );

        let replaced = tool
            .execute(
                json!({
                    "file_path": path.clone(),
                    "old_string": "x",
                    "new_string": "y",
                    "replace_all": true,
                }),
                ctx(session).with_authorized_write_path(&path),
            )
            .await;
        assert!(!replaced.is_error, "{}", replaced.content);
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "y\ny\n");
        let structured = replaced.metadata.expect("metadata")["structuredResult"].clone();
        assert_eq!(structured["matchCount"], 2);
    }

    #[tokio::test]
    async fn reports_missing_match_with_strategy_hint() {
        let session = "edit-nomatch";
        let tool = EditFileTool::new();
        let path = seed("nomatch", "e.txt", "hello\n", session);
        let output = tool
            .execute(
                json!({ "file_path": path.clone(), "old_string": "nope", "new_string": "y" }),
                ctx(session),
            )
            .await;
        assert!(output.is_error);
        assert_eq!(
            output.content,
            format!(
                "FILE_EDIT_MATCH_NOT_FOUND: No match found for the specified old_string in \
                 {path}.\n{MATCH_NOT_FOUND_HINT}"
            )
        );
    }

    #[tokio::test]
    async fn creates_file_when_old_string_is_empty() {
        let session = "edit-create";
        let tool = EditFileTool::new();
        let path = temp_dir("create").join("nested/f.txt");
        let _ = std::fs::remove_file(&path);
        let display = path.display().to_string();
        let output = tool
            .execute(
                json!({ "file_path": display.clone(), "old_string": "", "new_string": "fresh" }),
                ctx(session).with_authorized_write_path(&path),
            )
            .await;
        assert!(!output.is_error, "{}", output.content);
        assert_eq!(output.content, format!("Created: {display}"));
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "fresh");
        let structured = output.metadata.expect("metadata")["structuredResult"].clone();
        assert_eq!(structured["type"], "create");
        assert_eq!(structured["postCommitErrorCode"], "");
    }

    #[tokio::test]
    async fn reports_missing_file_when_old_string_is_present() {
        let tool = EditFileTool::new();
        let path = temp_dir("absent").join("g.txt");
        let _ = std::fs::remove_file(&path);
        let display = path.display().to_string();
        let output = tool
            .execute(
                json!({ "file_path": display.clone(), "old_string": "a", "new_string": "b" }),
                ctx("edit-absent"),
            )
            .await;
        // Missing targets are distinguished from unread existing targets.
        assert_eq!(
            output.content,
            format!("FILE_NOT_FOUND: File does not exist: {display}")
        );

        file_state::global().mark_read("edit-absent", &display, "", None, None, false);
        let output = tool
            .execute(
                json!({ "file_path": display.clone(), "old_string": "a", "new_string": "b" }),
                ctx("edit-absent"),
            )
            .await;
        assert_eq!(
            output.content,
            format!("FILE_NOT_FOUND: File does not exist: {display}")
        );
    }

    #[test]
    fn fuzzy_matching_covers_all_five_strategies() {
        assert_eq!(
            find_actual_string("let a = 1;", "a = 1").as_deref(),
            Some("a = 1")
        );
        // 策略 2：搜索串用弯引号，正文用 ASCII 引号。
        assert_eq!(
            find_actual_string("say \"hi\"", "say \u{201C}hi\u{201D}").as_deref(),
            Some("say \"hi\"")
        );
        // 策略 2 反向：正文用弯引号，搜索串用 ASCII 引号 → 反查回原文子串。
        assert_eq!(
            find_actual_string("say \u{201C}hi\u{201D}", "say \"hi\"").as_deref(),
            Some("say \u{201C}hi\u{201D}")
        );
        // 策略 3：**搜索串**行尾带空白（旧实现以 `!trimmedSearch.equals(
        // searchString)` 为进入条件，故正文带空白而搜索串不带时该策略不触发）。
        assert_eq!(
            find_actual_string("one\ntwo\n", "one   \ntwo").as_deref(),
            Some("one\ntwo")
        );
        // 策略 4：搜索串是 CRLF。
        assert_eq!(
            find_actual_string("a\nb", "a\r\nb").as_deref(),
            Some("a\nb")
        );
        // 策略 5：制表 ↔ 4 空格双向。
        assert_eq!(find_actual_string("    x", "\tx").as_deref(), Some("    x"));
        assert_eq!(find_actual_string("\tx", "    x").as_deref(), Some("\tx"));
        assert_eq!(find_actual_string("abc", "zzz"), None);
    }

    #[test]
    fn count_matches_is_non_overlapping_and_terminates_on_empty_needle() {
        assert_eq!(count_matches("aaaa", "aa"), 2);
        assert_eq!(count_matches("abc", "z"), 0);
        // 旧实现在此死循环；本实现按字符边界计数。
        assert_eq!(count_matches("ab", ""), 3);
        assert_eq!(count_matches("", ""), 1);
    }
}
