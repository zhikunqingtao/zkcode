//! `Read` 工具——按行范围读取文本文件，`cat -n` 风格行号输出。
//!
//! 对照旧 `tool/impl/FileReadTool.java`（只读权威规格）：工具名 `Read`、
//! 入参 `file_path` / `offset` / `limit`、行号列宽 6 右对齐 + 制表符分隔、
//! 输出行数上限 10 000、错误码 `FILE_NOT_FOUND` / `FILE_TOO_LARGE` /
//! `FILE_BINARY_UNSUPPORTED` / `FILE_READ_IO_FAILED`。
//!
//! 差异（留痕 docs/compatibility.md §4）：旧 `MAX_SIZE_BYTES` = 200 MiB 仅
//! 用于「拒读超大文件」，本实现保留该阈值，另按交付判据对**输出内容**加
//! 1 MiB 上限截断（执行器的 1 MiB 兜底之上的工具内早停，避免先读满内存）。

use futures::future::BoxFuture;
use serde_json::json;
use tokio::io::AsyncReadExt;

use crate::atomic::sha256_hex;
use crate::file_state::{self, TextPage, session_key};
use crate::input::{failure, optional_usize, required_str, resolve_path};
use crate::tool::{Tool, ToolContext, ToolOutput};

/// 拒读阈值（旧 `MAX_SIZE_BYTES = 200 * 1024 * 1024` 逐字对照）。
pub const MAX_READ_FILE_BYTES: u64 = 200 * 1024 * 1024;

/// 输出行数上限（旧 `MAX_OUTPUT_LINES = 10_000` 逐字对照）。
pub const MAX_READ_OUTPUT_LINES: usize = 10_000;

/// 输出内容字节上限（交付判据：1 MiB 截断）。
pub const MAX_READ_OUTPUT_BYTES: usize = 1024 * 1024;

/// 行号列宽（旧 `String.format("%6d\t%s", …)`）。
const LINE_NUMBER_WIDTH: usize = 6;

/// 文本文件读取工具（名 `Read`）。
#[derive(Clone, Copy, Debug, Default)]
pub struct ReadFileTool;

/// 行范围切片结果。
struct Slice {
    /// 已渲染文本（含行号前缀）。
    body: String,
    /// 无行号前缀的原始正文（对照旧 `String.join("\n", selectedLines)`，
    /// 用作 [`file_state`] 台账的已读快照）。
    raw: String,
    /// 实际渲染行数。
    lines: usize,
    /// 是否因行数或字节上限提前停止。
    truncated: bool,
}

impl Tool for ReadFileTool {
    fn batch_mode(&self, input: &serde_json::Value) -> crate::BatchMode {
        // Ordered pages update one contiguous coverage record. Keep full
        // reads parallel; an explicit range or encoding must not race another
        // observation (including a path alias resolved during admission).
        if ["offset", "limit", "encoding"]
            .iter()
            .any(|key| input.get(key).is_some())
        {
            crate::BatchMode::Serial
        } else {
            crate::BatchMode::Independent
        }
    }

    fn name(&self) -> &'static str {
        "Read"
    }

    fn description(&self) -> &'static str {
        "Read a local text file with line numbers, or inspect a PNG/JPEG/GIF/WebP/BMP image. \
         Text supports 1-based offset/limit. Before Edit or overwrite, read the whole file \
         from line 1, continuing at each nextOffset without gaps. Images are bounded to 10 MiB and 40 million pixels."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {
                "file_path": {
                    "type": "string",
                    "description": "Absolute path, or path relative to the session workspace."
                },
                "offset": {
                    "type": "integer",
                    "description": "1-based line number to start reading from (default 1)."
                },
                "limit": {
                    "type": "integer",
                    "description": "Maximum number of lines to read (default 10000)."
                },
                "encoding": { "type": "string", "enum": ["UTF-8", "UTF-16LE", "UTF-16BE", "GB18030", "ISO-8859-1"], "description": "Explicit encoding. Unmarked non-UTF-8 defaults to a read-only Latin-1 preview; specify the actual encoding to allow editing." }
            },
            "required": ["file_path"]
        })
    }

    /// 只读工具（旧 `FileReadTool.java:115` `isReadOnly` → `true`）。
    fn is_read_only(&self, _input: &serde_json::Value) -> bool {
        true
    }

    fn produces_trusted_images(&self) -> bool {
        true
    }

    fn execute(&self, input: serde_json::Value, ctx: ToolContext) -> BoxFuture<'_, ToolOutput> {
        Box::pin(async move { run(input, ctx).await })
    }
}

/// 执行主体（入参校验 → 元数据体检 → 读取 → 行切片 → 结果组装）。
async fn run(input: serde_json::Value, ctx: ToolContext) -> ToolOutput {
    let raw_path = match required_str(&input, "file_path") {
        Ok(value) => value,
        Err(output) => return output,
    };
    let path = resolve_path(raw_path, &ctx);
    if crate::image_read::is_image_path(&path) {
        return crate::image_read::read(path, ctx).await;
    }
    let display = path.display().to_string();
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(nix::fcntl::OFlag::O_NONBLOCK.bits());
    let file = match options.open(&path).await {
        Ok(file) => file,
        Err(error) => return failure("FILE_NOT_FOUND", format!("{display}: {error}")),
    };
    let metadata = match file.metadata().await {
        Ok(metadata) => metadata,
        Err(error) => {
            return failure("FILE_NOT_FOUND", format!("{display}: {error}"));
        }
    };
    if !metadata.is_file() {
        return failure("FILE_NOT_FOUND", format!("{display} is not a regular file"));
    }
    if metadata.len() > MAX_READ_FILE_BYTES {
        return failure(
            "FILE_TOO_LARGE",
            format!(
                "{display} is {} bytes, exceeding the {MAX_READ_FILE_BYTES} byte limit",
                metadata.len()
            ),
        );
    }
    let mut bytes = Vec::new();
    if let Err(error) = file
        .take(MAX_READ_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .await
    {
        return failure("FILE_READ_IO_FAILED", format!("{display}: {error}"));
    }
    if bytes.len() as u64 > MAX_READ_FILE_BYTES {
        return failure("FILE_TOO_LARGE", "File grew beyond the read limit");
    }
    let encoding = match input.get("encoding") {
        None => None,
        Some(serde_json::Value::String(value)) => Some(value.as_str()),
        Some(_) => {
            return failure(
                "FILE_ENCODING_UNSUPPORTED",
                "encoding must be a supported string",
            );
        }
    };
    let content_sha256 = sha256_hex(&bytes);
    let text = match crate::text_encoding::decode(&bytes, encoding) {
        Ok(text) => text,
        Err(code) => {
            return failure(
                code,
                "File cannot be decoded safely with the selected encoding",
            );
        }
    };
    finish(&display, &text, &content_sha256, &input, &ctx)
}

/// 结果组装（行切片 + 已读台账记账 + `structuredResult` 元数据，对照旧
/// metadata 七元组）。
fn finish(
    display: &str,
    decoded: &crate::text_encoding::DecodedText,
    content_sha256: &str,
    input: &serde_json::Value,
    ctx: &ToolContext,
) -> ToolOutput {
    let text = &decoded.text;
    let total_lines = text.lines().count();
    let start_line = optional_usize(input, "offset").unwrap_or(1).max(1);
    let limit = optional_usize(input, "limit")
        .unwrap_or(MAX_READ_OUTPUT_LINES)
        .clamp(1, MAX_READ_OUTPUT_LINES);
    let slice = render(text, start_line, limit);
    let next_offset = start_line + slice.lines;
    let has_more = next_offset <= total_lines;
    let stalled = slice.truncated && slice.lines == 0;
    let overwrite_eligible = file_state::global().mark_text_read(
        session_key(ctx.session_id()),
        display,
        &TextPage {
            content: &slice.raw,
            start: start_line,
            limit,
            lines: slice.lines,
            has_more,
            digest: (!stalled && !decoded.fallback && decoded.reversible).then_some(content_sha256),
            format: decoded.format,
        },
    );
    if stalled {
        return failure(
            "FILE_READ_LINE_TOO_LONG",
            format!(
                "Line {start_line} exceeds the 1 MiB output limit. Narrow the search with Grep. This file cannot be overwritten through this preview."
            ),
        );
    }
    let mut body = if decoded.fallback {
        format!(
            "Encoding fallback: ISO-8859-1 preview only; encoding was not identified. Read again with the actual encoding (for example GB18030) before editing.\n{}",
            slice.body
        )
    } else if !decoded.reversible {
        format!(
            "Encoding is not byte-reversible; this view does not authorize an overwrite.\n{}",
            slice.body
        )
    } else {
        slice.body
    };
    if has_more {
        body.insert_str(0, &format!("[Read continues: nextOffset={next_offset}]\n"));
    }
    let mut output = ToolOutput::ok(body);
    output.metadata = Some(json!({
        "structuredResult": {
            "filePath": display,
            "numLines": slice.lines,
            "startLine": start_line,
            "totalLines": total_lines,
            "encoding": decoded.format.encoding.name(),
            "encodingFallback": decoded.fallback,
            "encodingReversible": decoded.reversible,
            "bom": decoded.format.bom,
            "truncated": slice.truncated,
            "hasMore": has_more,
            "nextOffset": if has_more { Some(next_offset) } else { None },
            "contentSha256": content_sha256,
            "overwriteEligible": overwrite_eligible,
        }
    }));
    output
}

/// 渲染 `[start_line, start_line + limit)` 行，附 `cat -n` 风格行号。
fn render(text: &str, start_line: usize, limit: usize) -> Slice {
    // Reserve room for the model-visible continuation and encoding notices.
    const PAGE_BYTES: usize = MAX_READ_OUTPUT_BYTES - 256;
    let mut body = String::new();
    let mut raw: Vec<&str> = Vec::new();
    let mut lines = 0;
    let mut truncated = false;
    for (index, line) in text.lines().enumerate().skip(start_line - 1) {
        if lines >= limit {
            truncated = true;
            break;
        }
        if line.len() > PAGE_BYTES - body.len() {
            truncated = true;
            break;
        }
        let rendered = format!("{:>LINE_NUMBER_WIDTH$}\t{line}\n", index + 1);
        if body.len() + rendered.len() > PAGE_BYTES {
            truncated = true;
            break;
        }
        body.push_str(&rendered);
        raw.push(line);
        lines += 1;
    }
    Slice {
        body,
        raw: raw.join("\n"),
        lines,
        truncated,
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    use super::*;

    fn ctx() -> ToolContext {
        let (tx, _rx) = mpsc::unbounded_channel();
        ToolContext::new(CancellationToken::new(), tx)
    }

    async fn read(input: serde_json::Value) -> ToolOutput {
        ReadFileTool.execute(input, ctx()).await
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("zk-read-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    #[tokio::test]
    async fn reads_all_lines_with_line_numbers() {
        let path = temp_dir("all").join("a.txt");
        std::fs::write(&path, "alpha\nbeta\n").expect("write");
        let output = read(json!({ "file_path": path.to_str().expect("utf8") })).await;
        assert!(!output.is_error);
        assert_eq!(output.content, "     1\talpha\n     2\tbeta\n");
        let metadata = output.metadata.expect("metadata");
        let structured = &metadata["structuredResult"];
        assert_eq!(structured["numLines"], 2);
        assert_eq!(structured["totalLines"], 2);
        assert_eq!(structured["hasMore"], false);
    }

    #[tokio::test]
    async fn honours_offset_and_limit_window() {
        let path = temp_dir("window").join("b.txt");
        std::fs::write(&path, "l1\nl2\nl3\nl4\n").expect("write");
        let output = read(json!({
            "file_path": path.to_str().expect("utf8"),
            "offset": 2,
            "limit": 2,
        }))
        .await;
        assert_eq!(
            output.content,
            "[Read continues: nextOffset=4]\n     2\tl2\n     3\tl3\n"
        );
        let metadata = output.metadata.expect("metadata");
        let structured = &metadata["structuredResult"];
        assert_eq!(structured["startLine"], 2);
        assert_eq!(structured["hasMore"], true);
        assert_eq!(structured["nextOffset"], 4);
    }

    #[tokio::test]
    async fn rejects_missing_path_and_binary_content() {
        let missing = read(json!({})).await;
        assert!(missing.is_error);
        assert!(missing.content.starts_with("MISSING_PARAMETER: "));

        let absent = read(json!({ "file_path": "/nope/zk-does-not-exist.txt" })).await;
        assert!(absent.content.starts_with("FILE_NOT_FOUND: "));

        let path = temp_dir("binary").join("c.bin");
        std::fs::write(&path, [0x00, 0x01, 0x02]).expect("write");
        let binary = read(json!({ "file_path": path.to_str().expect("utf8") })).await;
        assert!(binary.is_error);
        assert!(binary.content.starts_with("FILE_BINARY_UNSUPPORTED: "));
    }

    #[tokio::test]
    async fn truncates_output_at_one_mib() {
        let path = temp_dir("truncate").join("d.txt");
        let line = "x".repeat(1024);
        let content = std::iter::repeat_n(line.as_str(), 2048)
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&path, content).expect("write");
        let output = read(json!({ "file_path": path.to_str().expect("utf8") })).await;
        assert!(!output.is_error);
        assert!(output.content.len() <= MAX_READ_OUTPUT_BYTES);
        let metadata = output.metadata.expect("metadata");
        assert_eq!(metadata["structuredResult"]["truncated"], true);
    }
}
