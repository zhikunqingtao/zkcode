//! `Grep` 工具——正则搜索文件内容（三种输出模式 + 行上下文）。
//!
//! 对照旧 `tool/impl/GrepTool.java`（只读权威规格）：工具名 `Grep`、入参
//! `pattern` / `path` / `glob` / `type` / `output_mode` / `-i` / `-A` / `-B` /
//! `-C` / `multiline` / `head_limit`（默认 250）/ `offset`、`output_mode`
//! 三态（`content` / `files_with_matches`（默认）/ `count`）、结果字符上限
//! 20 000、输出行上限 10 000、截断标记 `"\n[Results truncated]"`。
//!
//! 差异（留痕 docs/compatibility.md §4）：
//! - 旧实现 shell 外挂 `ripgrep`（`rg --hidden -n …`），本实现改为**进程内**
//!   `regex` + [`ignore`] 遍历——去掉对外部二进制的运行时依赖，也免去 shell
//!   注入面；`--hidden` 语义保留（隐藏文件参与搜索）、`.gitignore` 语义
//!   保留（rg 默认行为），VCS 元目录排除；
//! - 沿用 `ignore` 的文件类型定义和 glob 规则，保留目录忽略与受保护路径过滤。
//!   未识别的 `type` 退化为「按该扩展名过滤」；
//! - `content` 模式输出格式对齐 rg：命中行 `path:line:text`、上下文行
//!   `path-line-text`。

use std::fmt::Write as _;
use std::path::Path;

use futures::future::BoxFuture;
use ignore::overrides::{Override, OverrideBuilder};
use ignore::types::{Types, TypesBuilder};
use serde_json::json;

use crate::input::{RESULTS_TRUNCATED, bool_or, failure, optional_str, required_str, resolve_path};
use crate::tool::{Tool, ToolContext, ToolOutput};

/// 默认输出行上限（旧 `DEFAULT_HEAD_LIMIT = 250` 逐字对照）。
pub const DEFAULT_GREP_HEAD_LIMIT: usize = 250;

/// 结果字符上限（旧 `MAX_RESULT_SIZE_CHARS = 20_000`）。
pub const MAX_GREP_RESULT_CHARS: usize = 20_000;

/// 输出行硬上限（旧 `MAX_OUTPUT_LINES = 10_000`）。
pub const MAX_GREP_OUTPUT_LINES: usize = 10_000;

/// 单文件读取上限（超限跳过，避免把巨型文件读进内存）。
const MAX_GREP_FILE_BYTES: u64 = 8 * 1024 * 1024;

/// 输出模式（旧 `output_mode` 三态）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// 逐命中行输出（含上下文）。
    Content,
    /// 仅列命中文件（默认）。
    FilesWithMatches,
    /// 每文件命中计数。
    Count,
}

/// 一次搜索的全部选项（自入参解析而来）。
struct Options {
    /// 编译后的正则。
    regex: regex::Regex,
    /// 整文件多行匹配（旧 `multiline`）。
    multiline: bool,
    /// 输出模式。
    mode: Mode,
    /// 命中行前置上下文行数（旧 `-B` / `-C`）。
    before: usize,
    /// 命中行后置上下文行数（旧 `-A` / `-C`）。
    after: usize,
    /// Match globs relative to the search root, independent of the display path.
    globs: Override,
    types: Types,
}

/// 内容正则搜索工具（名 `Grep`）。
#[derive(Clone, Copy, Debug, Default)]
pub struct GrepTool;

impl Tool for GrepTool {
    fn batch_mode(&self, _input: &serde_json::Value) -> crate::BatchMode {
        crate::BatchMode::Independent
    }

    fn name(&self) -> &'static str {
        "Grep"
    }

    fn description(&self) -> &'static str {
        "Search file contents with a regular expression. Supports output modes \
         (content / files_with_matches / count), context lines and path filters."
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {
                "pattern": { "type": "string", "description": "Regular expression to search for." },
                "path": { "type": "string", "description": "File or directory to search (default: working directory)." },
                "glob": { "type": "string", "description": "Only search files whose relative path matches this glob." },
                "include": { "type": "string", "description": "Alias of glob." },
                "exclude": { "type": "string", "description": "Skip files whose relative path matches this glob." },
                "type": { "type": "string", "description": "File type filter, e.g. rust, ts, py." },
                "output_mode": {
                    "type": "string",
                    "enum": ["content", "files_with_matches", "count"],
                    "description": "Output shape (default files_with_matches)."
                },
                "-i": { "type": "boolean", "description": "Case insensitive search." },
                "-A": { "type": "integer", "description": "Lines of trailing context (content mode)." },
                "-B": { "type": "integer", "description": "Lines of leading context (content mode)." },
                "-C": { "type": "integer", "description": "Lines of context on both sides (content mode)." },
                "multiline": { "type": "boolean", "description": "Let the pattern span line boundaries." },
                "head_limit": { "type": "integer", "description": "32-bit integer maximum result lines (default 250); <=0 disables paging and ignores offset, total output caps still apply." },
                "offset": { "type": "integer", "description": "Non-negative 32-bit integer lines to skip; offset + head_limit + 1 must fit in 2147483647." }
            },
            "required": ["pattern"]
        })
    }

    /// 只读工具（旧 `GrepTool.java:155` `isReadOnly` → `true`）。
    fn is_read_only(&self, _input: &serde_json::Value) -> bool {
        true
    }

    fn execute(&self, input: serde_json::Value, ctx: ToolContext) -> BoxFuture<'_, ToolOutput> {
        Box::pin(async move { run(input, ctx).await })
    }
}

/// 执行主体（选项解析 → 目标体检 → `spawn_blocking` 搜索 → 结果组装）。
async fn run(input: serde_json::Value, ctx: ToolContext) -> ToolOutput {
    let root = match optional_str(&input, "path") {
        Some(raw) => resolve_path(raw, &ctx),
        None => ctx.working_dir().to_path_buf(),
    };
    let options = match parse(&input, &root) {
        Ok(options) => options,
        Err(output) => return output,
    };
    let workspace = ctx.working_dir().to_path_buf();
    let display = root.display().to_string();
    let Ok(meta) = tokio::fs::metadata(&root).await else {
        return failure(
            "GREP_PATH_NOT_FOUND",
            format!("Path does not exist: {display}"),
        );
    };
    let (head_limit, offset, paging_enabled) = match paging(&input) {
        Ok(paging) => paging,
        Err(output) => return output,
    };
    let Ok(found) = tokio::task::spawn_blocking(move || {
        search(&root, &workspace, &options, offset, head_limit)
    })
    .await
    else {
        return failure(
            "GREP_SEARCH_FAILED",
            format!("{display}: search task failed"),
        );
    };
    if found.lines == 0 && meta.is_file() {
        if found.skipped_large > 0 {
            return failure(
                "GREP_FILE_TOO_LARGE",
                "File exceeds the Grep limit of 8 MiB. Use Read with offset and limit.",
            );
        }
        if found.unreadable > 0 {
            return failure("GREP_SEARCH_FAILED", "Could not read the requested file.");
        }
    }
    finish(found, offset, paging_enabled)
}

/// 入参 → [`Options`]（正则编译失败 → `GREP_PATTERN_INVALID`）。
fn parse(input: &serde_json::Value, root: &Path) -> Result<Options, ToolOutput> {
    let pattern = required_str(input, "pattern")?;
    let multiline = bool_or(input, "multiline", false);
    let regex = regex::RegexBuilder::new(pattern)
        .case_insensitive(bool_or(input, "-i", false))
        .multi_line(multiline)
        .dot_matches_new_line(multiline)
        .build()
        .map_err(|error| failure("GREP_PATTERN_INVALID", format!("{pattern}: {error}")))?;
    let mode = match optional_str(input, "output_mode") {
        Some("content") => Mode::Content,
        Some("count") => Mode::Count,
        Some("files_with_matches") | None => Mode::FilesWithMatches,
        Some(other) => {
            return Err(failure(
                "GREP_OUTPUT_MODE_INVALID",
                format!("Unsupported output_mode: {other}"),
            ));
        }
    };
    let context = if mode == Mode::Content {
        context_lines(input, "-C", 0)?
    } else {
        0
    };
    let before = if mode == Mode::Content {
        context_lines(input, "-B", context)?
    } else {
        0
    };
    let after = if mode == Mode::Content {
        context_lines(input, "-A", context)?
    } else {
        0
    };
    Ok(Options {
        regex,
        multiline,
        mode,
        before,
        after,
        globs: compile_globs(input, root)
            .map_err(|e| failure("GREP_GLOB_INVALID", e.to_string()))?,
        types: file_types(optional_str(input, "type"))
            .map_err(|e| failure("GREP_TYPE_INVALID", e.to_string()))?,
    })
}

fn exact_i32(input: &serde_json::Value, key: &str, default: i32) -> Result<i32, ToolOutput> {
    let Some(raw) = input.get(key).filter(|value| !value.is_null()) else {
        return Ok(default);
    };
    let parsed = raw
        .as_i64()
        .and_then(|value| i32::try_from(value).ok())
        .or_else(|| raw.as_str().and_then(|value| value.parse::<i32>().ok()))
        .or_else(|| {
            raw.as_f64()
                .filter(|value| value.fract() == 0.0)
                .and_then(|value| value.to_string().parse::<i32>().ok())
        });
    parsed.ok_or_else(|| {
        failure(
            "GREP_ARGUMENT_INVALID",
            format!("{key} must be a 32-bit integer"),
        )
    })
}

fn context_lines(
    input: &serde_json::Value,
    key: &str,
    default: usize,
) -> Result<usize, ToolOutput> {
    let value = exact_i32(input, key, i32::try_from(default).unwrap_or(i32::MAX))?;
    usize::try_from(value).map_err(|_| {
        failure(
            "GREP_ARGUMENT_INVALID",
            format!("{key} must be non-negative in content mode"),
        )
    })
}

fn paging(input: &serde_json::Value) -> Result<(usize, usize, bool), ToolOutput> {
    let head = exact_i32(
        input,
        "head_limit",
        i32::try_from(DEFAULT_GREP_HEAD_LIMIT).unwrap_or(250),
    )?;
    if head <= 0 {
        return Ok((MAX_GREP_OUTPUT_LINES, 0, false));
    }
    let offset = exact_i32(input, "offset", 0)?;
    if offset < 0 || i64::from(offset) + i64::from(head) + 1 > i64::from(i32::MAX) {
        return Err(failure(
            "GREP_ARGUMENT_INVALID",
            "offset must be non-negative and offset + head_limit + 1 must not exceed 2147483647",
        ));
    }
    Ok((
        usize::try_from(head)
            .unwrap_or(MAX_GREP_OUTPUT_LINES)
            .min(MAX_GREP_OUTPUT_LINES),
        usize::try_from(offset).unwrap_or(0),
        true,
    ))
}

/// Preserve the source tool's ordered rg --glob arguments, including !pattern.
fn compile_globs(input: &serde_json::Value, root: &Path) -> Result<Override, ignore::Error> {
    let mut builder = OverrideBuilder::new(root);
    for key in ["glob", "include"] {
        if let Some(pattern) = optional_str(input, key) {
            builder.add(pattern)?;
        }
    }
    if let Some(exclude) = optional_str(input, "exclude") {
        builder.add(&format!("!{exclude}"))?;
    }
    builder.build()
}

fn file_types(name: Option<&str>) -> Result<Types, ignore::Error> {
    let Some(name) = name else {
        return Ok(Types::empty());
    };
    match TypesBuilder::new().add_defaults().select(name).build() {
        Err(ignore::Error::UnrecognizedFileType(_)) => {
            let mut fallback = TypesBuilder::new();
            fallback.add("extension", &format!("*.{}", globset::escape(name)))?;
            fallback.select("extension").build()
        }
        result => result,
    }
}

/// Only the requested page occupies the output budget or contributes file
/// references to a later context reload. Skip before rendering, even past 10k.
#[derive(Default)]
struct Found {
    skip: usize,
    limit: usize,
    lines: usize,
    files: usize,
    key_files: Vec<String>,
    body: String,
    chars: usize,
    truncated: bool,
    skipped_large: usize,
    unreadable: usize,
}

impl Found {
    fn push(&mut self, line: impl FnOnce() -> String) {
        if self.skip > 0 {
            self.skip -= 1;
            return;
        }
        if self.lines >= self.limit {
            self.truncated = true;
            return;
        }
        let line = line();
        let needed = line.chars().count() + usize::from(self.lines > 0);
        if self.chars + needed > MAX_GREP_RESULT_CHARS {
            self.truncated = true;
            // Keep the next page aligned to whole lines. A single oversized
            // record still needs a bounded preview that advances the cursor.
            if self.lines == 0 {
                self.body.extend(line.chars().take(MAX_GREP_RESULT_CHARS));
                self.lines = 1;
            }
            return;
        }
        if self.lines > 0 {
            self.body.push('\n');
        }
        self.body.push_str(&line);
        self.lines += 1;
        self.chars += needed;
    }
}

fn finish(found: Found, offset: usize, paging_enabled: bool) -> ToolOutput {
    let mut content = found.body;
    if found.lines == 0 && found.skipped_large + found.unreadable == 0 {
        content.push_str(if offset > 0 {
            "No more results"
        } else {
            "No matches found"
        });
    }
    if found.truncated {
        if !paging_enabled {
            content.push_str("\n[To continue set head_limit=250 and offset to nextOffset]");
        }
        let _ = write!(
            content,
            "\n[nextOffset={}]{RESULTS_TRUNCATED}",
            offset + found.lines
        );
    }
    if found.skipped_large + found.unreadable > 0 {
        let _ = write!(
            content,
            "\n[Incomplete search: {} files over 8 MiB, {} unreadable entries]",
            found.skipped_large, found.unreadable
        );
    }
    let mut output = ToolOutput::ok(content);
    output.metadata = Some(json!({
        "structuredResult": {
            "numLines": found.lines,
            "numFiles": found.files,
            "keyFileReferences": found.key_files,
            "truncated": found.truncated,
            "nextOffset": found.truncated.then_some(offset + found.lines),
            "skippedLargeFiles": found.skipped_large,
            "unreadableEntries": found.unreadable,
        }
    }));
    output
}

fn search(root: &Path, workspace: &Path, options: &Options, offset: usize, limit: usize) -> Found {
    let mut found = Found {
        skip: offset,
        limit,
        ..Found::default()
    };
    if root.is_file() {
        scan_file(workspace, root, options, &mut found);
        return found;
    }
    // Apply caller globs *after* the standard ignore rules. WalkBuilder::overrides
    // would allow a positive glob to include files ignored by the project.
    let globs = options.globs.clone();
    let mut builder = ignore::WalkBuilder::new(root);
    builder
        .hidden(false)
        .follow_links(false)
        .sort_by_file_path(std::cmp::Ord::cmp)
        .types(options.types.clone())
        .filter_entry(move |entry| {
            let directory = entry.file_type().is_some_and(|kind| kind.is_dir());
            crate::safe_file::search_entry(entry)
                && (entry.depth() == 0 || !globs.matched(entry.path(), directory).is_ignore())
        });
    for entry in builder.build() {
        if found.truncated {
            break;
        }
        let Ok(entry) = entry else {
            found.unreadable += 1;
            continue;
        };
        if entry.file_type().is_some_and(|kind| kind.is_file()) {
            scan_file(workspace, entry.path(), options, &mut found);
        }
    }
    found
}

/// 单文件搜索（二进制 / 超大文件跳过；按模式渲染输出行）。
fn scan_file(workspace: &Path, path: &Path, options: &Options, found: &mut Found) {
    use std::io::Read;
    let mut open = std::fs::OpenOptions::new();
    open.read(true);
    #[cfg(unix)]
    {
        use nix::fcntl::OFlag;
        use std::os::unix::fs::OpenOptionsExt;
        open.custom_flags((OFlag::O_NONBLOCK | OFlag::O_NOFOLLOW).bits());
    }
    let Ok(file) = open.open(path) else {
        found.unreadable += 1;
        return;
    };
    let Ok(metadata) = file.metadata() else {
        found.unreadable += 1;
        return;
    };
    if !metadata.is_file() {
        found.unreadable += 1;
        return;
    }
    if metadata.len() > MAX_GREP_FILE_BYTES {
        found.skipped_large += 1;
        return;
    }
    let mut bytes = Vec::new();
    if file
        .take(MAX_GREP_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .is_err()
    {
        found.unreadable += 1;
        return;
    }
    if bytes.len() as u64 > MAX_GREP_FILE_BYTES {
        found.skipped_large += 1;
        return;
    }
    // A BOM identifies UTF-16 text even when ASCII code units contain NUL bytes.
    let bom = encoding_rs::Encoding::for_bom(&bytes).is_some();
    if !bom && bytes.iter().take(8 * 1024).any(|byte| *byte == 0) {
        return;
    }
    let (text, _, malformed) = encoding_rs::UTF_8.decode(&bytes);
    if bom && malformed {
        found.unreadable += 1;
        return;
    }
    if bom && text.as_bytes().iter().take(8 * 1024).any(|byte| *byte == 0) {
        return;
    }
    // A result must resolve to the same file when passed to Read or Edit.
    let label = path
        .strip_prefix(workspace)
        .unwrap_or(path)
        .to_string_lossy()
        .into_owned();
    let previous = found.lines;
    let mut hits = hit_lines(&text, options).peekable();
    if hits.peek().is_none() {
        return;
    }
    match options.mode {
        Mode::FilesWithMatches => found.push(|| label),
        Mode::Count => found.push(|| format!("{label}:{}", hits.count())),
        Mode::Content => {
            let mut after_until = 0;
            for (index, body) in text.lines().enumerate() {
                let number = index + 1;
                let hit = hits.peek().copied();
                let separator = if hit == Some(number) {
                    hits.next();
                    after_until = number.saturating_add(options.after);
                    ':'
                } else if number <= after_until || hit.is_some_and(|n| n - number <= options.before)
                {
                    '-'
                } else if hit.is_none() {
                    break;
                } else {
                    continue;
                };
                found.push(|| format!("{label}{separator}{number}{separator}{body}"));
                if found.truncated {
                    break;
                }
            }
        }
    }
    if found.lines > previous {
        found.files += 1;
        if found.key_files.len() < 20 {
            found.key_files.push(path.to_string_lossy().into_owned());
        }
    }
}

/// Content includes all touched lines. Count counts match-start lines once.
/// Advance the regex and line cursors together
/// using byte offsets including CRLF, without rescanning earlier prefixes.
fn hit_lines<'a>(text: &'a str, options: &'a Options) -> impl Iterator<Item = usize> + 'a {
    let mut matches = options.regex.find_iter(text).peekable();
    let mut end = 0;
    text.split_inclusive('\n')
        .enumerate()
        .filter_map(move |(i, raw)| {
            let hit = if options.multiline {
                let start = end;
                end += raw.len();
                while matches.peek().is_some_and(|m| {
                    m.start() < start && (options.mode == Mode::Count || m.end() <= start)
                }) {
                    matches.next();
                }
                matches
                    .peek()
                    .is_some_and(|m| m.start() < end || (m.start() == end && !raw.ends_with('\n')))
            } else {
                let line = raw
                    .strip_suffix('\n')
                    .map_or(raw, |s| s.strip_suffix('\r').unwrap_or(s));
                options.regex.is_match(line)
            };
            hit.then_some(i + 1)
        })
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    use super::*;

    fn ctx(working_dir: &Path) -> ToolContext {
        let (tx, _rx) = mpsc::unbounded_channel();
        ToolContext::new(CancellationToken::new(), tx).with_working_dir(working_dir)
    }

    /// 固定树：`a.rs`（两处命中）/ `b.txt`（一处命中）/ `c.rs`（无命中）。
    fn fixture(tag: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("zk-grep-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("mkdir");
        std::fs::write(
            root.join("a.rs"),
            "fn alpha() {}\nlet x = 1;\nfn beta() {}\n",
        )
        .expect("w");
        std::fs::write(root.join("b.txt"), "prefix\nfn gamma() {}\nsuffix\n").expect("w");
        std::fs::write(root.join("c.rs"), "no hits here\n").expect("w");
        root
    }

    #[tokio::test]
    async fn scoped_matches_can_be_read_without_resolving_to_a_different_file() {
        let root = fixture("scoped-results");
        let nested = root.join("src");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(nested.join("a.rs"), "fn target() {}\n").unwrap();
        for path in [Path::new("src"), nested.as_path()] {
            let output = GrepTool
                .execute(json!({"pattern": "target", "path": path}), ctx(&root))
                .await;
            let read = crate::ReadFileTool
                .execute(json!({"file_path": output.content}), ctx(&root))
                .await;
            assert!(read.content.contains("fn target() {}"), "{}", read.content);
            assert_eq!(
                output.metadata.unwrap()["structuredResult"]["keyFileReferences"],
                json!([nested.join("a.rs")])
            );
        }
    }

    #[tokio::test]
    async fn glob_overrides_follow_ripgrep_basename_directory_and_negation_rules() {
        let root = fixture("glob-rules");
        std::fs::create_dir_all(root.join("src/vendor")).unwrap();
        std::fs::write(root.join(".ignore"), "ignored.rs\n").unwrap();
        for file in [
            "src/a.rs",
            "src/ignored.rs",
            "src/vendor/a.rs",
            "src/b.ts",
            "src/x.min.ts",
            "src/.env",
        ] {
            std::fs::write(root.join(file), "target\n").unwrap();
        }
        for (filter, expected) in [
            (json!({"glob":"!*.ts"}), "src/a.rs\nsrc/vendor/a.rs"),
            (json!({"glob":"a.rs"}), "src/a.rs\nsrc/vendor/a.rs"),
            (json!({"glob":"src/*.rs"}), "src/a.rs"),
            (
                json!({"glob":"*.rs", "include":"*.ts", "exclude":"vendor"}),
                "src/a.rs\nsrc/b.ts\nsrc/x.min.ts",
            ),
            (json!({"include":"*.ts", "exclude":"*.min.ts"}), "src/b.ts"),
        ] {
            let mut input = filter;
            input["pattern"] = json!("target");
            let result = GrepTool.execute(input.clone(), ctx(&root)).await;
            assert_eq!(result.content, expected, "{input}");
        }
    }

    #[tokio::test]
    async fn type_filter_uses_language_definitions_and_keeps_literal_extension_fallback() {
        let root = fixture("language-types");
        for file in ["example.mts", "example.tsx", "example.py", "sample.myext"] {
            std::fs::write(root.join(file), "target").unwrap();
        }
        for (name, expected) in [
            ("ts", "example.mts\nexample.tsx"),
            ("python", "example.py"),
            ("myext", "sample.myext"),
        ] {
            let result = GrepTool
                .execute(json!({"pattern":"target", "type":name}), ctx(&root))
                .await;
            assert_eq!(result.content, expected, "{name}");
        }
    }

    #[tokio::test]
    async fn bom_text_is_searchable_with_the_same_line_numbers_as_read() {
        let root = fixture("bom-search");
        for (name, bytes) in [
            ("one", b"\xef\xbb\xbfhit\n".as_slice()),
            ("two", b"\xff\xfeh\0i\0t\0\r\0\n\0"),
            ("three", b"\xfe\xff\0h\0i\0t\0\n"),
        ] {
            std::fs::write(root.join(name), bytes).unwrap();
        }
        let result = GrepTool
            .execute(
                json!({"pattern":"^hit$", "output_mode":"content"}),
                ctx(&root),
            )
            .await;
        assert_eq!(result.content, "one:1:hit\nthree:1:hit\ntwo:1:hit");
        let malformed = root.join("incomplete");
        std::fs::write(&malformed, b"\xff\xfeh").unwrap();
        let result = GrepTool
            .execute(json!({"path":malformed,"pattern":"hit"}), ctx(&root))
            .await;
        assert!(result.is_error && result.content.starts_with("GREP_SEARCH_FAILED"));
    }

    #[tokio::test]
    async fn multiline_offsets_span_utf8_crlf_and_merge_overlapping_context() {
        let root = fixture("multiline-span");
        std::fs::write(
            root.join("d.rs"),
            "前言\r\n头\r\n尾\r\n正文\r\n头\r\n尾\r\n",
        )
        .unwrap();
        let mut query = json!({"pattern":r"^头\r?\n尾", "multiline":true, "glob":"d.rs", "output_mode":"content", "-C": 1});
        let result = GrepTool.execute(query.clone(), ctx(&root)).await;
        assert_eq!(
            result.content,
            "d.rs-1-前言\nd.rs:2:头\nd.rs:3:尾\nd.rs-4-正文\nd.rs:5:头\nd.rs:6:尾"
        );
        query["output_mode"] = json!("count");
        assert_eq!(GrepTool.execute(query, ctx(&root)).await.content, "d.rs:2");
    }

    #[tokio::test]
    async fn paging_skips_before_output_limits_and_indexes_only_returned_files() {
        let root = fixture("deep-offset");
        std::fs::write(root.join("a.rs"), "match\n".repeat(MAX_GREP_OUTPUT_LINES)).unwrap();
        std::fs::write(root.join("b.txt"), "match two\nmatch three\n").unwrap();
        std::fs::write(root.join("c.rs"), "match hidden\n").unwrap();
        let result = GrepTool
            .execute(
                json!({"pattern":"match", "output_mode":"content", "head_limit":1,"offset":10000}),
                ctx(&root),
            )
            .await;
        assert_eq!(
            result.content,
            format!("b.txt:1:match two\n[nextOffset=10001]{RESULTS_TRUNCATED}")
        );
        let meta = result.metadata.unwrap()["structuredResult"].clone();
        assert_eq!(meta["numFiles"], 1);
        assert_eq!(meta["keyFileReferences"], json!([root.join("b.txt")]));
        assert_eq!(meta["nextOffset"], 10001);
    }

    #[tokio::test]
    async fn char_limit_preserves_complete_lines_and_next_page() {
        let root = fixture("char-window");
        let line = "字".repeat(12000);
        std::fs::write(root.join("a.rs"), format!("{line}\n{line}\n")).unwrap();
        let mut query = json!({"pattern":"字","output_mode":"content"});
        let first = GrepTool.execute(query.clone(), ctx(&root)).await;
        assert_eq!(
            first.content,
            format!("a.rs:1:{line}\n[nextOffset=1]{RESULTS_TRUNCATED}")
        );
        query["head_limit"] = json!(0);
        let disabled = GrepTool.execute(query.clone(), ctx(&root)).await;
        assert!(disabled.content.contains("head_limit=250"));
        assert!(disabled.content.contains("nextOffset=1"));
        query["head_limit"] = json!(250);
        query["offset"] = first.metadata.unwrap()["structuredResult"]["nextOffset"].clone();
        let second = GrepTool.execute(query, ctx(&root)).await;
        assert_eq!(second.content, format!("a.rs:2:{line}"));
    }

    #[tokio::test]
    async fn oversized_input_does_not_report_a_complete_negative_search() {
        let root = fixture("large-file");
        let file = root.join("big.log");
        std::fs::File::create(&file)
            .unwrap()
            .set_len(MAX_GREP_FILE_BYTES + 1)
            .unwrap();
        let single = GrepTool
            .execute(json!({"pattern":"fn","path":file}), ctx(&root))
            .await;
        assert!(single.is_error && single.content.contains("GREP_FILE_TOO_LARGE"));
        let directory = GrepTool.execute(json!({"pattern":"fn"}), ctx(&root)).await;
        assert!(directory.content.contains("Incomplete search"));
        assert_eq!(
            directory.metadata.unwrap()["structuredResult"]["skippedLargeFiles"],
            1
        );
    }

    #[test]
    fn exact_paging_context_validation_and_disabled_offset() {
        assert_eq!(
            paging(&json!({"head_limit":0,"offset":"ignored"})).unwrap(),
            (MAX_GREP_OUTPUT_LINES, 0, false)
        );
        assert_eq!(
            paging(&json!({"head_limit":-1,"offset":-9})).unwrap(),
            (MAX_GREP_OUTPUT_LINES, 0, false)
        );
        assert_eq!(
            paging(&json!({"head_limit":"2","offset":1})).unwrap(),
            (2, 1, true)
        );
        for value in [
            json!({"head_limit":1.5}),
            json!({"offset":-1}),
            json!({"head_limit":2_147_483_647_i64}),
            json!({"offset":2_147_483_647_i64}),
        ] {
            assert!(
                paging(&value)
                    .unwrap_err()
                    .content
                    .starts_with("GREP_ARGUMENT_INVALID")
            );
        }
        assert!(
            parse(
                &json!({"pattern":"x", "output_mode":"content", "-A":-1}),
                Path::new(".")
            )
            .is_err()
        );
        assert!(
            parse(
                &json!({"pattern":"x", "output_mode":"count", "-A":-1}),
                Path::new(".")
            )
            .is_ok()
        );
    }

    #[tokio::test]
    async fn broad_search_excludes_protected_descendants_but_explicit_root_is_searchable() {
        let root = fixture("protected");
        let explicit = root.join("node_modules");
        std::fs::create_dir_all(explicit.join("node_modules")).unwrap();
        std::fs::write(explicit.join("visible.js"), "fn package").unwrap();
        std::fs::write(explicit.join("node_modules/hidden.js"), "fn nested").unwrap();
        std::fs::write(root.join(".ENV.production"), "fn secret").unwrap();
        let broad = GrepTool
            .execute(json!({"pattern":"fn", "glob":"**/*"}), ctx(&root))
            .await;
        assert!(
            !broad.content.contains("visible")
                && !broad.content.contains("hidden")
                && !broad.content.contains("ENV")
        );
        let narrow = GrepTool
            .execute(json!({"pattern":"fn", "path":explicit}), ctx(&root))
            .await;
        assert_eq!(narrow.content, "node_modules/visible.js");
        let single = GrepTool
            .execute(
                json!({"pattern":"fn", "path":root.join("a.rs")}),
                ctx(&root),
            )
            .await;
        assert!(single.content.ends_with("a.rs"));
    }

    #[tokio::test]
    async fn lists_matching_files_by_default() {
        let root = fixture("files");
        let output = GrepTool
            .execute(json!({ "pattern": "^fn " }), ctx(&root))
            .await;
        assert!(!output.is_error, "{}", output.content);
        let mut lines: Vec<&str> = output.content.lines().collect();
        lines.sort_unstable();
        assert_eq!(lines, vec!["a.rs", "b.txt"]);
        let metadata = output.metadata.expect("metadata");
        assert_eq!(metadata["structuredResult"]["numFiles"], 2);
    }

    #[tokio::test]
    async fn content_mode_emits_line_numbers_and_context() {
        let root = fixture("content");
        let output = GrepTool
            .execute(
                json!({ "pattern": "beta", "output_mode": "content", "-B": 1, "type": "rust" }),
                ctx(&root),
            )
            .await;
        assert_eq!(output.content, "a.rs-2-let x = 1;\na.rs:3:fn beta() {}");
    }

    #[tokio::test]
    async fn zero_context_paging_counts_only_matching_lines() {
        let root = fixture("context-paging");
        for context in [0, 2] {
            let output = GrepTool
                .execute(
                    json!({"pattern":"^fn ", "output_mode":"content", "type":"rust",
                           "-C":context, "-A":0, "-B":0, "head_limit":1, "offset":1}),
                    ctx(&root),
                )
                .await;
            assert_eq!(output.content, "a.rs:3:fn beta() {}");
        }
    }

    #[tokio::test]
    async fn count_mode_and_glob_filter_narrow_results() {
        let root = fixture("count");
        let output = GrepTool
            .execute(
                json!({ "pattern": "fn ", "output_mode": "count", "glob": "*.rs" }),
                ctx(&root),
            )
            .await;
        assert_eq!(output.content, "a.rs:2");
    }

    #[tokio::test]
    async fn head_limit_truncates_and_bad_inputs_are_rejected() {
        let root = fixture("limits");
        let capped = GrepTool
            .execute(
                json!({ "pattern": "fn ", "output_mode": "content", "head_limit": 1 }),
                ctx(&root),
            )
            .await;
        assert!(
            capped.content.ends_with(RESULTS_TRUNCATED),
            "{}",
            capped.content
        );

        let missing = GrepTool.execute(json!({}), ctx(&root)).await;
        assert!(missing.content.starts_with("MISSING_PARAMETER: "));

        let bad_regex = GrepTool
            .execute(json!({ "pattern": "a(" }), ctx(&root))
            .await;
        assert!(bad_regex.content.starts_with("GREP_PATTERN_INVALID: "));

        let bad_mode = GrepTool
            .execute(
                json!({ "pattern": "a", "output_mode": "weird" }),
                ctx(&root),
            )
            .await;
        assert!(bad_mode.content.starts_with("GREP_OUTPUT_MODE_INVALID: "));

        let absent = GrepTool
            .execute(json!({ "pattern": "a", "path": "nope" }), ctx(&root))
            .await;
        assert!(absent.content.starts_with("GREP_PATH_NOT_FOUND: "));
    }

    #[tokio::test]
    async fn case_insensitive_and_multiline_flags_apply() {
        let root = fixture("flags");
        let insensitive = GrepTool
            .execute(json!({ "pattern": "FN ALPHA", "-i": true }), ctx(&root))
            .await;
        assert_eq!(insensitive.content, "a.rs");

        let multiline = GrepTool
            .execute(
                json!({ "pattern": "alpha.*beta", "multiline": true, "glob": "a.rs" }),
                ctx(&root),
            )
            .await;
        assert_eq!(multiline.content, "a.rs");
    }
}
