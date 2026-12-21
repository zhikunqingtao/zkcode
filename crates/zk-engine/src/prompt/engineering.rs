//! Task-scoped adaptations of engineering examples, constraints, error recovery,
//! security and code style. Keep examples close to production schemas and omit
//! unavailable operations from restricted sessions.

use std::collections::BTreeSet;

const EXAMPLES: &[(&str, &str)] = &[
    (
        "ListDir",
        r#"ListDir 按目录核实路径，例 `{"path":"src","max_entries":30}`。"#,
    ),
    (
        "Glob",
        r#"Glob 查文件，例 `{"pattern":"src/**/*.rs","max_results":30}`。"#,
    ),
    (
        "Grep",
        r#"Grep 查内容，例 `{"pattern":"fn parse","glob":"**/*.rs","output_mode":"content","-C":2,"head_limit":20}`。分页或截断的结果只覆盖当前范围。"#,
    ),
    (
        "Read",
        r#"Read 从第 1 行起计数，大文件按需分段，例 `{"file_path":"src/lib.rs","offset":1,"limit":80}`。"#,
    ),
    (
        "Edit",
        r#"Edit 使用文件原文，例 `{"file_path":"src/lib.rs","old_string":"let count = 0","new_string":"let count = 1"}`。匹配失败或不唯一时重读目标并补足上下文，避免误改同名位置。"#,
    ),
    (
        "Write",
        r#"Write 写入完整内容，例 `{"file_path":"docs/usage.md","content":"用法\n"}`。先确认目标和覆盖范围，避免用片段覆盖原文。"#,
    ),
    (
        "Bash",
        r#"Bash 执行项目实际支持的命令，例如 Rust 工作区的 `{"command":"cargo test --locked --lib"}`。需登记交付文件时用前台 declared_outputs 声明相对路径和操作，核对文件回执。"#,
    ),
];

const BOUNDARIES: &str =
    "独立只读查询可并行。修改同一路径或依赖上一操作的步骤应串行，写前核对最新状态，写后检查差异。";
const RECOVERY: &str = "构建失败先定位第一处根因，用最小复现验证修正，再复测关联调用。超时或连接中断先核实进程和已有结果，确认可安全重试后再缩小范围。";
const SECURITY: &str = "在服务端按资源校验授权，验证输入类型、大小和解析后的路径边界。SQL 使用参数绑定，命令参数与外部文本分离，页面按输出位置转义。日志和报错移除密钥与私人数据。";
const STYLE: &str = "代码沿用项目格式和依赖锁。Rust 用 Result 传播可恢复错误，避免对外部输入直接 unwrap。TypeScript 收窄外部类型，Python 用上下文管理器释放资源。覆盖空输入、边界值和失败路径。";

pub(super) fn append(items: &mut Vec<&'static str>, enabled: &BTreeSet<String>) {
    for &(tool, hint) in EXAMPLES {
        if enabled.contains(tool) {
            items.push(hint);
        }
    }
    if ["Edit", "Write", "Bash"]
        .iter()
        .any(|name| enabled.contains(*name))
    {
        items.extend([BOUNDARIES, RECOVERY, SECURITY, STYLE]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zk_tools::{
        BashTool, EditFileTool, GlobTool, GrepTool, ListDirectoryTool, ReadFileTool, Tool,
        WriteFileTool,
    };

    #[test]
    fn examples_match_the_actual_enabled_tool_and_input_schema() {
        let tools: [&dyn Tool; 7] = [
            &ListDirectoryTool,
            &GlobTool,
            &GrepTool,
            &ReadFileTool,
            &EditFileTool::new(),
            &WriteFileTool::new(),
            &BashTool,
        ];
        assert_eq!(EXAMPLES.len(), tools.len());
        for tool in tools {
            let mut items = Vec::new();
            append(&mut items, &BTreeSet::from([tool.name().into()]));
            let examples: Vec<_> = items.iter().filter(|line| line.contains('`')).collect();
            assert_eq!(examples.len(), 1);
            let line = examples[0];
            assert!(line.starts_with(tool.name()));
            let example: serde_json::Value =
                serde_json::from_str(line.split('`').nth(1).unwrap()).unwrap();
            let schema = tool.parameters();
            for key in example.as_object().unwrap().keys() {
                assert!(
                    schema["properties"].get(key).is_some(),
                    "{} {key}",
                    tool.name()
                );
            }
            jsonschema::validator_for(&schema)
                .unwrap()
                .validate(&example)
                .unwrap();
        }
    }

    #[test]
    fn mutation_rules_are_scoped_to_the_current_catalog() {
        let mut items = Vec::new();
        append(&mut items, &BTreeSet::from(["Read".into()]));
        assert_eq!(items.len(), 1);
        assert!(items[0].starts_with("Read "));
        items.clear();
        append(&mut items, &BTreeSet::from(["Edit".into()]));
        assert_eq!(&items[1..], &[BOUNDARIES, RECOVERY, SECURITY, STYLE]);
    }
}
