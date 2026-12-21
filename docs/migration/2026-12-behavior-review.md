# 从 ZhikunCode 全树复查到 zkcode 行为验证

本文记录上一阶段的范围和测试。后续涉及工具实际执行、活动恢复、记忆、Rust 代码分析及 Python 服务的变更见[执行链路复查与实测](2026-12-execution-review.md)。

本次在 zkcode 主线 `8240930d38590cdbd4f72d75d806f23e5d834cec` 的本地工作区继续开发。对照源为本地 ZhikunCode `d506c32c9a19ae2c44380ae77828f51037b177eb` 及下述本地文件。未同步远端分支。上次[增量核对](2026-12-native-parity.md)以 53 个提交涉及的 246 个净变动路径为主，这会漏掉更早存在、后来未改动的实现，也会漏掉两端已有同名结构但调用链断开的情况。

## 范围和复核方法

[来源清单](2026-12-source-inventory.json)记录版本、工作区来源、逐组文件数、摘要、zkcode 检查入口和取舍。源树 4,579 个受版本管理的文件，加上已识别的 8 个后端新增文件，另有 7 个已跟踪文件以本地版本覆盖，计 4,587 条路径、236 组。另两份本地 decision-model 资料只记录状态。四份被忽略的项目技能在 additional 单独登记，未计入总数。

| 路径 | 数量 | 复核方向 |
| --- | ---: | --- |
| backend | 1,181 | 含 705 份 Java 生产源码和 412 份 Java 测试。按领域查找 Rust 入口和负例，核查权限、持久化、终态与通知 |
| frontend | 580 | React 入口、状态归属、回执、移动布局和浏览器测试 |
| python-service、tools | 64 + 27 | 侧车、分析契约、Office 回归工具与样例 |
| docs | 2,654 | 其中 SWE-bench 1,963 条。区分复用的评测方法与仅供对照的历史证据 |
| scripts、.zhikun、.github、configuration、workspace、根目录 | 29 + 5 + 9 + 1 + 20 + 17 | 本机开发、能力目录、项目技能、维护脚本、部署与示例 |

每个文件都按路径、模式和 Git blob 参与清点。reviewEntry 是复查起点，可能是同一领域的模块或目录。**路径覆盖率不能换算为功能完成率**。下表说明沿实际执行链路核对到的具体差异。未逐条复现全部 Java 测试、文档案例或历史线上请求。

从 zkcode 根目录复算，第二条逐行打印分组、路径、模式和 blob，可按主题筛选。两条均不写源仓。

```sh
python3 -B scripts/migration/audit-current-tree.py --source ../zhikuncode --check
python3 -B scripts/migration/audit-current-tree.py --source ../zhikuncode --paths
```

## 本轮补齐的行为

| 从源仓追踪的能力 | zkcode 中的可观察行为和实现 | 复核要点 |
| --- | --- | --- |
| QueryEngine、工作台验收标准和工程提示 | [需求提取](../../crates/zk-engine/src/acceptance_criteria.rs)保留中文自然语言要求，排除围栏内示例。自动[项目提示](../../crates/zk-engine/src/prompt/workspace.rs)只探测固定文件名与类型，不读文件正文，不覆盖 PROJECT.md。[工程示例](../../crates/zk-engine/src/prompt/engineering.rs)按实际工具集生成 | 编号需求、普通段落、无效路径、精简工具集和自定义提示。根据已结算及本轮用量给出预算提示，不强制消耗预算 |
| 主对话与子任务续写 | [引擎](../../crates/zk-engine/src/engine.rs)只拼接因输出上限截断且由本轮续写标记连接的可见答复，分支隔离，工具调用仍受有效工具集合与网关限制 | [执行回归](../../crates/zk-engine/tests/engine_flow.rs)覆盖截断、跨工具边界、伪造调用拒绝和后续轮次，不因拼接重放工具 |
| NotificationService、VerifyJourney | 原先 UI 能接收提醒，后端生产端缺口已补。[证据归属](../../crates/zk-db/src/evidence.rs)查验当前持久根任务、调用、后处理、失败结论及复核历史。[运行事件](../../crates/zk-db/src/run.rs)对同一 Run 和 bundle 去重，推送到所属会话 | 仅覆盖 HTTP 和浏览器旅程确定失败。临时会话、子任务、已复核、归属不明、证据不足不触发。消息不带正文和地址。崩溃发生在通知前仍需查持久证据 |
| 工作台任务导航、最近结果和活动 | 会话列表点[按任务状态查找](../../frontend/src/components/session/SessionTaskFinder.tsx)，按标题、目录或要求搜索。查看[最近一次任务](../../frontend/src/components/session/SessionOutcome.tsx)的完成项、遗留问题、交付、工具活动及验证状态。桌面和移动端共用数据 | [工作台查询](../../crates/zk-db/src/workbench.rs)按关系取最近 500 个可见持久根会话。当前执行树内的实际工具活动含子任务，返回最近 200 条及总数，排除内部运行作用域、参数与输出。保留文件检查点和工具进度归属 |
| 交付文件和验收证据 | [交付视图](../../crates/zk-server/src/api/workbench/delivery.rs)按同路径最新声明处理覆盖与删除，优先展示 HTML 等可打开文件。查询保留原始清单，独立核验磁盘内容。验收要求与证据逐项关联 | 最近 50 次完成的根运行，累计达到 2,048 条后停止继续取历史运行。数据库读取完成后在阻塞线程执行摘要核验，预算 128 MiB、2 秒。内容变化、链接替换、超限和缺失均不可冒充核验通过 |
| 团队异常检测与单人中止 | [数据层](../../crates/zk-db/src/team.rs)在快照里统计调用和用量，当前运行的实际工具记录产生重复、连错、停滞规则。[中止接口](../../crates/zk-server/src/api/swarm.rs)校验会话、团队队列、父子归属和当前尝试，按运行登记[审计](../../crates/zk-db/src/anomaly.rs) | [告警面板](../../frontend/src/components/apos/AnomalyAlertPanel.tsx)核对真实回执，超时、错配和清理待确认均保留提示。快照不发送工具输入。默认关闭，详见[阈值与取消语义](../configuration.md#团队异常提醒与中止) |
| 方案验证、文件检索、网页读取 | [VerifyPlanExecution](../../crates/zk-tools/src/verify_plan.rs)区分显式命令和预期描述，校验工作区内文件及字面内容。Glob 稳定排序。[WebFetch](../../crates/zk-tools/src/web_fetch/markdown.rs)从 HTML 生成带链接的 Markdown，解析相对链接，不自动下载图片 | 检查仅有预期文字时不启动进程、路径越界、链接别名、解码、大小和文档结构 |
| LSP 变更影响 | [changeImpact](../../crates/zk-tools/src/lsp/impact.rs)按文件和起止行查重叠符号及直接调用者，最多 16 个符号、256 个调用者，过滤工作区外位置 | 语言服务无法给出完整调用层次时保留不确定性。五种语言实测符号和释放，直接调用者实测覆盖 TypeScript |
| 命令、技能与插件 | `/advisor` 生成决策建议草稿。`/doctor` 和诊断接口复用进程 RSS 和工作区可用空间检测。补入[项目技能](../../.zkcode/skills)中的网页回归、长页截图、代码翻译、子代理协作。[手动技能入口](../../crates/zk-server/src/ws/inbound.rs)将模型和工具限制传到实际运行 | [技能联测](../../crates/zk-server/tests/skill_ws.rs)核对受限工具和失败分支。未知工具、无效模型、须 fork 的请求不能静默扩权。插件只装载本机声明，重名冲突避免部分替换，声明不会执行 Hook |
| MCP 服务和上下文 | [目录](../../crates/zk-mcp/src/manager/services.rs)区分服务、能力开关和用户偏好。17 项预置默认开放其中 4 项，覆盖 83 项中的 25 项。另增[可选配置](../../crates/zk-mcp/src/profiles.rs)，GitHub、阿里云、Context7 分别限制 7、5、2 项工具 | [参数整理](../../crates/zk-mcp/src/schema.rs)遍历定义、条件、依赖和组合分支，去除例子等注解，保留完整枚举、描述和字面数据。子进程环境收窄，自定义依赖变量需显式提供。见[配置步骤](../configuration.md#外部-mcp-服务) |

## 保留现有实现和暂缓范围

- Python 分析路由依赖的 Java OpenAPI 能力由 [Rust 接口](../../crates/zk-server/src/api/analysis_openapi.rs)对接。Office 保留[原生回归工具](../../tools/office-regression)。本轮未改 Python 业务服务，也未把前次 Python 全套结果算入本次。
- 不恢复独立简易工作台、过时别名、假成功命令、固定删除口令、旧数据补算、Java SPI/JAR 执行、Docker/JVM 部署或 Windows 执行器。保留 Rust 任务运行时、单一工作台和现有授权模型。
- 暂缓旧 Bridge 设备配对、外部 worker、旧版动态 McpAuthTool、自动安装插件及 Meoo、OSS、FlyAI 专用发布链。这些涉及新的信任边界、实际账号、执行隔离或发布所有权，当前没有完整验证条件。现有 HTTP MCP 服务仍可通过 [Rust OAuth](../../crates/zk-mcp/src/oauth/mod.rs) 和 [REST 授权接口](../../crates/zk-server/src/api/mcp.rs) 交互授权。MCP 阿里云查询与发布分开。
- 未引入过往成绩、案例图片、运行数据库、环境凭据、编号备份或旧浏览器脚本目录。源仓被忽略的文件只对选定材料作补查。对源仓忽略的四份 plans 只做设计主题复查。空响应、提示、主题相关能力按实际运行代码评估。Jev 决策层缺少独立校准与服务授权证据，未引入外部判定依赖。独立实验仓、私人文档及历史副本未纳入逐项等价核验。

## 可重复使用的 SWE-bench 接口

旧仓同时有自动改 Git 状态的适配器、汇总脚本和历史结果。新[适配器](../../scripts/testing/swe_bench.py)把预检、请求、补丁收集、评测结果核对分开，兼容 Python 3.9。输入每行至少有 `instance_id`、`repo`、40 位 `base_commit` 和 `problem_statement`，可带 `created_at`。不向模型提供答案补丁、测试补丁或 hints。

1. 每个案例准备独占的干净检出目录，HEAD 必须等于该案例基线。只使用可信项目或自行隔离的运行环境。将服务默认目录、索引数据库、日志、数据集及输出放到检出目录外，避免 `.zk/observability-events.jsonl` 引入额外改动。通过项目管理明确授权并取得项目 ID。不要将正在开发的仓库当作评测工作区。
2. 下方以环境变量表示绝对路径和已配置的模型名。第一条只做本地预检。显式加 `--execute` 会调用本机服务，所选模型可能联网计费，并以 ACCEPT_EDITS 修改该临时项目。只给 ListDir、Glob、Grep、Read、Edit、Write 六项工具，不提供命令执行工具。范围限制和事后补丁检查不能代替系统隔离。
3. 提交前写入独占 pending 记录。超时、返回不完整或失败时先凭 requestId 查明状态，脚本不会自动重放。成功时保留 runId、会话、用量、补丁和摘要。只接受普通生产 Python 文件，忽略文件、测试变动、链接、超限和二进制需人工检查。新文件用只读 diff 单独收集。
4. 收集时检查基线、输入摘要、补丁摘要和模型一致性，不覆盖已有输出。评测由独立环境执行。report 读取每个实例目录下的 patch.diff、report.json、test_output.txt，逐项核对补丁字节和结果字段，按仓库、年份和异常分类汇总。这里不上传成绩，也不执行数据集附带的测试代码。

```sh
adapter=scripts/testing/swe_bench.py
python3 -B "$adapter" run --dataset "$DATA" --workspace "$CASE_ROOT" --instance "$CASE_ID" --project "$PROJECT" --model "$MODEL" --output "$RECEIPTS"
# 仅在授权的评测目录执行上一条命令并追加 --execute
python3 -B "$adapter" collect --dataset "$DATA" --output "$RECEIPTS" --predictions "$PREDICTIONS"
python3 -B "$adapter" report --dataset "$DATA" --predictions "$PREDICTIONS" --model "$MODEL" --logs "$LOGS"
```

使用下列命令只读复算源仓保存的 300 个历史样例。139 条有通过证据、112 条有未通过证据、29 条缺少完整证据、20 条为空补丁。数字仅描述该批历史文件，不代表 zkcode 解题成绩。

```sh
d=../zhikuncode/docs/swe-bench
python3 -B scripts/testing/swe_bench.py report --dataset "$d/scripts/swe-bench-lite-full.jsonl" \
  --model zhikuncode --logs "$d/20260520/logs" --predictions "$d/20260520/all_preds.jsonl"
```

## 本轮验证记录

| 检查 | 观测到的结果 | 覆盖范围 |
| --- | --- | --- |
| Rust 工作区 | 3,473 项通过，0 失败，17 项默认忽略，36 项由过滤条件排除 | 分包和集成测试按顶层测试进程汇总，避免重复累计测试中的子进程 |
| 真实语言服务 | 单独运行 1 项通过 | 使用仓库已安装的 .runtime/lsp/current.json。TypeScript、Python、Rust、Go、Java 符号查询和释放。另核对 TypeScript 示例中恰好一个直接调用者 |
| 前端 | 182 份文件、1,631 项通过 | Node 22 的 Vitest、ESLint、tsc 和构建通过。仍有 Vite 大分块提示和 Monaco 源映射提示 |
| 浏览器 | 主流程 28 项和单独的 Read 历史加载用例通过，团队面板 37 项通过 | 主流程用 Rust 服务和本地模型响应。团队面板用隔离 HTTP/WS 数据，真实中止另由 Rust 测试覆盖。无头 Chrome 拒绝全屏，只验了拒绝分支 |
| 评测和开发脚本 | 6 项评测测试、10 项环境变量测试通过 | 含独立进程的真实 zk-server 与本机脚本模型。临时项目 Write 新文件，模型看不到测试标记，导出补丁含新增行，HEAD 与索引摘要均未变 |
| 清点、格式和契约 | 来源清单复算、Rustfmt、Clippy、契约、演示凭据库结构及 Git 差异检查通过 | 本机验证，对累计 281 份相关变动文件运行 Gitleaks 未命中。未用真实付费模型、外部 MCP 账号、个人手机或发布环境 |

在依赖已就绪的环境可执行以下命令。跳过的名称用于隔离包含临时 Git 操作的测试和同名匹配项。早期针对性验证曾触发隔离测试仓内部的提交夹具。本地 zkcode 与 zhikuncode 均未提交或推送。

```sh
cargo fmt --all -- --check
cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --locked --offline --no-fail-fast -- \
  --skip agent::worktree \
  --skip agent_worktree_acceptance \
  --skip git_regressions \
  --skip git_commit:: \
  --skip team_worker_cannot_expand_parent_request_tool_ceiling \
  --skip team_write_worker_uses_managed_worktree \
  --skip managed_worktree_binding_narrows \
  --skip linked_worktree_remains_valid \
  --skip history_pages_keep \
  --skip root_commit_diff_and \
  --skip blame_uses_literal \
  --skip scope_requires_a_saved \
  --skip invalid_revisions_traversal \
  --skip pre_cancel_blocks_only
ZK_LSP_MANIFEST="$PWD/.runtime/lsp/current.json" cargo test --locked --offline -p zk-tools --test lsp_native -- --ignored
cargo build --locked -p zk-server
ZK_E2E_SERVER_BINARY="${CARGO_TARGET_DIR:-$PWD/target}/debug/zk-server" python3 -B -m unittest discover -s scripts/testing -p 'test_*.py'
python3 -B -m unittest discover -s scripts/dev/tests -p 'test_exec_env.py'
./scripts/parity/check-contracts.sh
(cd frontend && npm run test:run && npm run lint && ./node_modules/.bin/tsc --noEmit && npm run build)
git diff --check
```
