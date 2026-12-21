# 从真实会话核对工具执行、恢复和文件编辑

本轮在 [执行链路复查](2026-12-execution-review.md) 的同一对本地工作树上继续核对。重点是多次工具调用之后，文件、下一次模型请求、实时消息和重开后的历史能否给出一致的结果。

文件回退、子目录搜索、工具状态和真实键盘操作见 [12 月 20 日追加复查](#2026-12-20-追加复查)。模型传输、子任务期限及用量结算的后续复查见[请求与终态核验](2026-12-transport-review.md)。

## 证据和复核方法

在源库静止、无 SQLite 旁文件时，从 zkcode 根目录运行 [只读统计脚本](../../scripts/migration/audit-session-shapes.py)。脚本直接以 `mode=ro&immutable=1` 读取数据库，启用 `query_only`，临时表在内存中处理，读取前后检查源文件元数据。它不启动源服务，不执行会话中的命令，只输出汇总。若源库仍在使用，改用一致的离线备份。

```sh
python3 -B scripts/migration/audit-session-shapes.py --source ../zhikuncode
```

| 原始记录 | 本次观察 | 对应检查 |
|---|---|---|
| sessions、messages | 1,909 个会话、58,476 条消息。253 个会话包含 30,270 次工具声明。按声明数最多的三个根会话分别有 2,132、1,314、975 次，其中 Edit 分别有 67、244、139 次 | 多步读写、重复标识、恢复后继续 |
| run_envelopes | 4,108 次运行，含根运行 2,468 次、子运行 1,640 次。根运行分布在 336 个会话，完成 1,820 次、失败 510 次、取消 91 次、中断 47 次。最长 443 轮，13 次超过 100 轮 | 压缩前后工具配对、取消与中断的可见状态 |
| 助手消息 | 4,470 条同批多调用，2,423 条含 Bash，406 条全是 Edit，470 条含 Agent。分类可重叠 | 写入顺序、并行读取、子任务调度 |
| 多个 Bash 的批次 | 1,503 批，1,502 批能匹配完整回执。30 批出现较早的 Bash 报错和其后 37 条明确标示未启动的 Bash 回执 | 用可观察的文件副作用验证失败后跳过，不从先后顺序推定因果 |
| run_event_log | 1,141 次运行保留 40,257 条 tool_finished。Bash 16,593、Read 8,251、Grep 5,092、Edit 2,980。Grep 有 325 条输出截断，Edit 有 196 条要求先读、10 条读取版本过期 | 搜索续页、读完再写、外部修改 |
| observability-events 日志 | 11 个日志文件含压缩卷，匹配 209 个运行标识。模型调用开始 3,458、完成 3,422、失败 33，恢复尝试 12、上下文压缩 11 | 交叉核对恢复和压缩确实出现在实际运行中 |

各表和日志的保留范围不同。3,194 条工具结束事件缺工具名，4,629 条缺 `isError`。缺字段、无回执和开始结束计数差异均单独看待，不推算整体成功率。原库没有导入 zkcode。回归用合成消息和临时文件重现上述结构，保留原会话隐私，也避免重做旧操作。

## 沿执行链路复核

### 批量调用与终态

Java 对照点为 `tool/StreamingToolExecutor.java` 的并发放行与完成处理、`tool/impl/BashTool.java` 的只读分类、`tool/agent/AgentTool.java` 的调度策略。改动前在临时目录复现了两个问题。延迟覆盖写和追加写同批返回成功，最终文件丢了追加内容。前一命令以非零值退出，后一个命令仍创建了文件。

- [工具声明](../../crates/zk-tools/src/tool.rs)提供并发类别和失败处理。[根与子运行共用的批次调度](../../crates/zk-engine/src/tool_batch.rs)先登记完整批次，按声明顺序处理相邻同类调用。组间重新检查能力，Skill 可收窄后续调用。存在能改写输入的执行前 Hook 时按序执行。
- 默认串行。独立查询和无显式分页或编码的 Read 可成组执行，任务查询和只读 Agent 在各自兼容组内运行。Bash 共享工作目录等会话状态，统一按序执行，避免靠命令字符串猜测副作用。后台提交返回后任务仍可继续运行。
- Bash 执行失败、效果未知或任务提交返回明确失败终态时，停止启动队列中剩余调用。已开始的组员按原流程完成。单次参数错误、权限拒绝沿用原处理，批次含未知工具仍整批拒绝。跳过的调用保留 `TOOL_NOT_STARTED`、`NOT_STARTED` 和取消终态，不伪造启动时间，不自动补跑。
- [执行器](../../crates/zk-tools/src/executor.rs)区分首次轮询前取消和已经执行后的清理，防止等待清理本身启动工具。[引擎](../../crates/zk-engine/src/engine.rs)用实际运行终态生成取消标记，实时推送和历史重载使用相同的公开元数据转换，不接受工具自报的顶层取消状态。

验证入口为 [engine_flow](../../crates/zk-engine/tests/engine_flow.rs) 的 `batch_order_`、[子任务工具范围](../../crates/zk-engine/tests/tool_ceiling.rs) 和 [团队等待与插话](../../crates/zk-engine/tests/runtime_migration.rs)。同时检查真实文件内容、未启动调用的持久化回执和模型收到的结果。

### 读取、查找、编辑

Java 对照点为 `service/FileStateCache.java` 和 `tool/impl` 下的 FileReadTool、FileEditTool、GrepTool。

- [会话内的读取状态](../../crates/zk-tools/src/file_state.rs)只累计同一文件从首行开始的连续范围，摘要和格式必须一致。页面断档、文件换版、编码变化、跨会话读取或超长行预览都不能拼成一次完整读取。缓存无需拼接所有正文。
- [编辑](../../crates/zk-tools/src/file_edit.rs)保留 BOM 和换行，包括宽松空白匹配的边界。[真实字节测试](../../crates/zk-tools/tests/text_encoding_tools.rs)同时验证成功写入和被拒时原文件不变。
- [搜索及其测试](../../crates/zk-tools/src/grep.rs)覆盖 UTF-8、CRLF、重叠上下文、跨页和输出截断。续页从实际返回位置继续，过大的输入明确提示搜索范围。

### 长会话与重连

Java 对照点为 `engine/MessageNormalizer.java` 和 `engine/CompactService.java`。源会话中观察到跨运行重复使用工具标识的情况，保留运行内唯一约束。

- [消息整理](../../crates/zk-engine/src/normalize.rs)、[分层压缩](../../crates/zk-engine/src/context/cascade.rs)和[压缩回退](../../crates/zk-engine/src/context/compact.rs)按所属轮次保留调用、回执与相关图片。用 443 轮合成数据覆盖重复 ID，避免跨轮错配。缺失结果保留效果未知。
- [分叉](../../crates/zk-db/src/session_fork.rs)允许被完整工具回执包围的运行中插话，重建时将插话放在该批回执之后，源记录和封存顺序保持原样。普通新用户消息仍划分轮次。团队等待期间插话只应用一次。
- [事件分发](../../frontend/src/api/dispatch.ts)和[消息仓库](../../frontend/src/store/messageStore.ts)在恢复后继续按所属运行定位工具，覆盖迟到事件、跨运行重名和终态残留。另修正 MCP 控件在禁用状态下的可读性，并等待可交互后检查。

### 上下文超限和恢复

按同一 Run 和同一请求标识关联日志，12 次 `collapse_drain` 恢复尝试均能匹配 HTTP 400 失败事件。其中 10 次所在的运行以 `model_finished` 结束，另有服务重启和用户取消各一次。这里只能确定恢复尝试和最终运行状态，不能确定每次是哪个压缩阶段起效。

对照 Java `engine/QueryEngine.java` 的 `isContextLimitError` 和 [Rust 恢复入口](../../crates/zk-engine/src/recovery.rs)，引擎已有明确上下文超限时的 400 处理。本轮为 [engine_flow](../../crates/zk-engine/tests/engine_flow.rs) 增加对应的合成错误，和 413 一起验证恢复后只重试一次、历史估算用量至少减半、用户原文不变、成功后无错误事件且只提交一次压缩完成钩子。没有把普通 400、限流或鉴权错误加入该重试路径。

## 前轮验证范围

- Rust 定向集成 202 项、单元 330 项通过。覆盖真实子进程、临时工作区、SQLite、协议与服务。排除涉及创建 Git 提交的工作树夹具。格式、全工作区全目标全特性 Clippy 和默认特性引擎 Clippy 均通过。
- 前端 187 个文件共 1,677 项测试通过，ESLint、TypeScript、生产端到端类型检查和 Vite 构建通过。构建有大分块提示。
- Chrome 连接真实 Rust 后端、全新临时数据库和本机脚本化模型服务，`production-backend.spec.ts` 13 项通过。服务二进制运行前后 SHA256 一致。覆盖断流与失败重载、会话切换、合并、Activity、设置及浅色和深色界面。未连接云模型或外部 MCP，未启动独立 Python 服务。
- 来源清单覆盖 4,587 条路径，Spring 137 条路由和 Axum 193 条路由中有 129 条方法及路径模板相同。契约检查通过。路由统计只用于定位差异，8 个旧接口的取舍见[执行复查](2026-12-execution-review.md)。

以下是定向回归的复核命令。预先准备锁定依赖、前端 node_modules 和 Chrome。使用独立临时目录，执行时不加载个人服务密钥。

```sh
set -eu
work=$(mktemp -d)
export TMPDIR="$work" CARGO_TARGET_DIR="$work/cargo" CARGO_PROFILE_DEV_DEBUG=0
export NO_PROXY=127.0.0.1,localhost,::1 no_proxy=127.0.0.1,localhost,::1
cargo test --offline --locked -p zk-engine -p zk-tools -p zk-db -p zk-protocol -p zk-server --all-features \
  --test roundtrip --test ws_tool_actor --test session_hook_ownership --test session_hook_lifecycle --test task_diagnostic_api --test session_snapshot_api --test tool_api \
  --test text_encoding_tools --test production_runtime_roundtrip --test session_tool_policy --test engine_flow --test tool_ceiling \
  --test runtime_migration --test declared_bash_artifacts --test ephemeral_shell --test concurrency_and_summarizer --test run_lifecycle --test image_roundtrip --no-fail-fast -- --skip managed_worktree_binding_narrows
cargo test --offline --locked -p zk-engine -p zk-tools -p zk-db -p zk-server --lib --all-features --no-fail-fast -- \
  context:: recovery::tests:: normalize:: task::runtime::tests background_bash_acceptance:: send_message::tests bash::background::tests history_orphan_tests session_fork:: grep::tests \
  file_read::tests file_edit::tests file_state::tests agent_tool::tests task_tools::tests tool_tracker::tests bash::tests \
  --skip agent::worktree --skip team_worker_cannot_expand_parent_request_tool_ceiling \
  --skip team_write_worker_uses_managed_worktree --skip managed_worktree_binding_narrows
cargo test --offline --locked -p zk-tools --lib --all-features -- executor::tests
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --offline --locked -- -D warnings
cargo clippy --locked --offline -p zk-engine --lib --tests -- -D warnings
cargo build --offline --locked -p zk-server --bin zk-server
cp "$CARGO_TARGET_DIR/debug/zk-server" "$work/server"
(
  cd frontend
  npm run test:run
  npm run lint
  ./node_modules/.bin/tsc --noEmit
  npm run typecheck:e2e:production
  ./node_modules/.bin/vite build --outDir "$work/ui"
  ZK_E2E_SERVER_BINARY="$work/server" ./node_modules/.bin/playwright test \
    --config playwright.production.config.ts --output "$work/playwright" production-backend.spec.ts
)
```

## 2026-12-20 修复与复验

对照 zhikuncode `d506c32c9a19` 和 zkcode `8240930d3859` 加本地改动。两个版本号只标识各自的基线。源端仅用于读取代码、历史统计和核对文件，本次执行请求均在 zkcode 的临时项目和独立数据库中完成。

### 从问题到可观察结果

| 执行环节 | 修复和判断依据 | 复验入口 |
| --- | --- | --- |
| 同步子任务 | [Agent](../../crates/zk-tools/src/agent_tool.rs) 等到终态时，只有 succeeded 返回成功。保留部分输出，后台受理单独处理。[执行器](../../crates/zk-engine/src/agent/executor.rs) 等到终态结果可读后再发布完成或失败事件。兄弟任务取消导致根用量不完整时，[任务运行时](../../crates/zk-engine/src/task/runtime.rs) 可将自身用量已结清的受影响子任务以 Partial 和 BUDGET_USAGE_INCOMPLETE 结算，根预算仍限制新调用。 | [运行、存储、消息与上层模型回读](../../crates/zk-server/tests/production_runtime_roundtrip.rs) |
| 工具结果与长会话 | [模型消息](../../crates/zk-llm/src/provider.rs) 统一记录工具失败语义，[Anthropic 适配](../../crates/zk-llm/src/anthropic.rs) 只对失败项发送 is_error=true。缺失结果明确标为未知且带错误标记。临时交接引用不写入[检查点](../../crates/zk-engine/src/context_checkpoint.rs)和压缩摘要。 | [长会话测试](../../crates/zk-engine/tests/runtime_migration.rs) 在取消、重开 SQLite、切换模型后检查 106 条结果、复用 ID、用户原文及 CRLF。另用本机模拟 Anthropic 流，同批读取一成一败，核对真实服务重启前后发出的请求中两项顺序、ID 和错误位。 |
| 工具历史与时序图 | [统一选择逻辑](../../frontend/src/store/selectors/toolHistory.ts) 结合运行、消息和工具调用 ID 关联结果，未收到结果时显示待确认。 | Chromium 实际渲染同 ID 的 Read 成功、Grep 失败、Edit 未决三项，详情、筛选和 PNG 导出通过。 |
| 文件写入与交付 | 重新核对授权时的目标路径。目录外获准写入保留工具回执，项目下载清单只收项目内文件。消除了已写入外部文件却返回 QUERY_RESULT_UNAVAILABLE 的矛盾。 | [HTTP 测试](../../crates/zk-server/tests/query_stream.rs) 覆盖拒绝与获准写入，[引擎测试](../../crates/zk-engine/tests/engine_flow.rs) 覆盖授权后父目录或文件被换成链接。 |
| 业务验收 | [工作台](../../crates/zk-server/src/api/workbench.rs) 区分模型答复、工具结束、文件一致性和业务证据。[证据绑定](../../crates/zk-db/src/workbench.rs) 在同一写事务内重新检查依据并整批写入。[会话结果](../../frontend/src/components/session/SessionOutcome.tsx) 分项显示。 | [接口测试](../../crates/zk-server/tests/workbench_api.rs) 覆盖仅回复未核验、文件匹配部分核验、技术检查与明确业务证据齐备后通过、事后改动需重新核验，以及无效批次不留下部分决定。 |

### 官方模型实测与对照

使用独立工作目录的 `policy.json` 和 `acceptance.txt` 两个合成文件。规则 TQ-8531 要求 east 满 68 元免运费，67 元收 7 元，west 仍为 75 元起免，其他字节不变。通过本机转发调用 DeepSeek 官方 `/v1/chat/completions`，请求和响应模型标识均为 `deepseek-flash`。两轮业务请求共 5 次生成，均收到 HTTP 200 和流结束标记。

1. 首轮只开放 Read、Edit。实测两次读、一次改，east.free_from 从 65 调整为 68。磁盘文件与独立预期逐字节一致，保留 CRLF。SHA256 从 `66e929baa98988429824bb6a2d2b7bd3a1ff9352f4580afa607a490b60ad2bcb` 变为 `b9b0c0a897868e564a6ecbb11310802b98d402750afe8133b44eac77db76aba3`。工作台核对 1/1 个文件，缺少业务验收依据，重启前后均为 PARTIAL。
2. 同库重启、同会话继续，只开放 Read。模型读取一次，回答“TQ-8531：east.free_from 65→68，PASS”。文件未变，新一轮没有新增已验收交付，状态为 NOT_VERIFIED。
3. 独立负例使用本机脚本化模型，只读取原文件并声称已改为 68。文件摘要保持原值，交付文件为零，重启前后均为 NOT_VERIFIED。

官方实测发生在最后一轮路径和验收逻辑调整之前。调整后复跑了只读负例、模拟 Anthropic 协议、工作台和生产页面回归，未重复付费调用。该对照验证了证据分层，未运行真实计费业务或外部 Anthropic 服务。

### 回归口径

- Rust 工作区按[行为复查的过滤范围](2026-12-behavior-review.md)运行，3,538 项通过、0 失败、18 忽略、36 过滤。已扣除环境变量测试的子进程重复报告。最后单独运行 engine_flow 85 项、query_stream 20 项和 workbench_api 6 项，全部通过，包含新增的路径重绑定用例，未累加到工作区结果。格式与全目标全特性 Clippy 通过。
- 单独启用 6 项默认忽略的集成测试。Rust 经 Unix socket 调用 Python 分析服务 1 项、Chromium 验证流程 4 项、真实语言服务器 1 项通过，覆盖 TypeScript、Python、Rust、Go、Java。测试可用 `ZK_ANALYSIS_TEST_PYTHON`、`PLAYWRIGHT_BROWSERS_PATH` 和 `ZK_LSP_MANIFEST` 指定隔离依赖。
- 前端 187 个文件、1,683 项测试通过。生产页面 29 项、代码分析页面 4 项通过。最后复跑生产页面子集 13 项通过。ESLint、类型检查和构建通过，Vite 有大分块提示。
- Python 分析服务 390 项通过、19 项按 Git 范围排除、19 条警告。测试工具 6 项、开发环境脚本 10 项通过。SWE 用例只验证隔离工作区和补丁产出，未评测公开榜单。
- 逐项比对 39 个默认工具，只有 Read、Edit 的说明变化。将二者说明还原到原字符串后复现旧摘要，随后同步[契约](../parity/tool-contract.json)及运行时摘要。来源清单和 HTTP 映射复查沿用前轮范围。外部对象存储发布仍按原决策暂缓，第三方 OAuth 和其他云厂商的真实业务接入仍需单独验收。
- 对照前后 5,746 个文件的 SHA256 与修改时间，变化为零。核对范围包含 zhikuncode 工作树中的受跟踪和未忽略文件、选取的源端数据库与日志、zkcode 原运行库文件。zhikuncode 的 Git 状态也与开始时一致。
- 工作区回归过滤了会写 Git 历史的夹具。一次独立定向复测同时选中了服务端库测试，其中 Git 夹具在一次性临时仓库创建提交，未向两个项目写入提交。

## 2026-12-20 追加复查

本次复核沿用上面的源码基线。先对照 Java 和真实会话找出易出错的场景，再用隔离工作区复现。源码清单复核仍覆盖 4,587 条路径、236 组。按方法和路径比对，Spring 137 项与 Axum 193 项中有 129 项相同。其余 8 条源端入口的去向见[路由对应表](2026-12-execution-review.md#如何复核)。这些计数用于定位审查范围，不能作为功能等价率。

### 从会话追到文件写入

[只读统计](../../scripts/migration/audit-session-shapes.py)新增了同一会话内的工具归属、重复写入和搜索统计。原有指标复算一致。结果取自现存的 1,909 个会话、58,476 条消息和 4,108 次运行。11 份可观测日志只关联到 209 次运行。

| 现存样本 | 发现和验证 |
| --- | --- |
| 1,651 次 Grep 声明，1,626 次给出路径，20 次的 glob 或 include 以 `!` 开头 | Java `GrepTool.buildRipgrepArgs` 和 `restoreSearchRootPaths` 同时涉及过滤和结果路径。Rust 在子目录搜索时会丢掉目录前缀，随后 Read 可能读到根目录同名文件。[Grep](../../crates/zk-tools/src/grep.rs)按搜索根匹配、按工作区返回路径，复查了否定和组合过滤、语言类型、扩展名与带 BOM 的 UTF-8/16 文件。目录忽略和受保护路径约束继续生效。 |
| 349 个会话有 4,961 条快照。按同会话、唯一工具标识匹配到 1,910 条，其中 Edit 1,863 条、Write 47 条。3,051 条未匹配，原因未知 | 匹配项对应 1,174 个助手批次。其中 336 批包含多条快照，285 组“批次与路径”发生重复写入。源库单会话快照正文的最大合计为 30,434,572 个 SQLite 文本字符，按 BLOB 计算为 40,375,706 字节。[列表查询](../../crates/zk-db/src/snapshot.rs)只取消息、路径和首次快照时间，同一批次同一路径只展示一次。 |
| 4,470 个多工具批次，其中 1,272 批至少有两次 Read、Grep 或 Glob。全库另有 548 次 TodoWrite 声明 | 对照 `QueryEngine` 的工具开始事件和 `TaskBoundaryTracker`，修复[分组状态](../../frontend/src/components/message/toolCallState.ts)、[回合归属](../../frontend/src/store/selectors/turnProjection.ts)和[时序图](../../frontend/src/utils/sequence-diagram-builder.ts)。区分排队、审批、未启动、取消、失败和未确认。并发工具乱序结束时保留仍在运行的名称，恢复详细历史时用助手消息区分重复工具标识，尾部任务边界保留在原轮次。 |

Java 的 `QueryEngine` 以助手消息开关事务，而 `FileEditTool` 和 `FileWriteTool` 将工具调用标识交给 `FileHistoryService.trackAppliedEdit`。`UndoCommandHandler` 又按事务消息查快照，并调用 `deleteAfterSeqNum`。直接沿用这几个局部约定会丢失回退归属。Rust 修正前的双文件测试得到两个工具 ID，实际撤销返回 `Nothing to undo`。

- [引擎](../../crates/zk-engine/src/engine.rs)将持久化的助手消息标识传给工具。快照与同批写入关联，工具回执仍保留独立工具标识。主会话按实际已授权且写入成功的项目文件登记撤销。子任务和外部调用传递各自的助手标识，不合并到父会话的自动撤销栈。
- [Edit](../../crates/zk-tools/src/file_edit.rs)在容错匹配后遇到内容未变的情况报告 `FILE_EDIT_NO_CHANGE`，保留原读状态。[NotebookEdit](../../crates/zk-tools/src/notebook.rs)在实际写入成功后才保存旧内容。拒绝写入不留假快照。
- [自动撤销](../../crates/zk-server/src/command/builtin/undo.rs)只接受无参数的 `/undo`。实测修正前 `/undo --help` 会恢复两个文件。修正后未知参数和单个文件名均被拒绝。按最近一批可核验的覆盖写入处理，保留聊天、回执和新增文件。若最近写入批次全部没有原始快照，会明确停止，不越过这一批去撤销更早的写入。临时会话不加入进程级自动撤销历史。
- [回退执行](../../crates/zk-engine/src/file_history/preview.rs)在写入前检查全批，先备份所有当前已有文件，再逐文件按预期内容写入。预检发现人工改动时整批不写。实际写入阶段若出现并发修改或 IO 失败，分别返回已恢复、失败和未处理项。多文件写入没有跨文件原子性。重启后需要用 `/rewind` 明确选取持久快照。没有原始快照时不能用后续中间版本代替原始内容自动撤销。两种命令都不撤销命令行、网络或数据库业务操作。

### 模型响应和工具执行

源库根运行按模型名包含 deepseek 筛选有 589 次，490 次有工具调用，10 次超过 100 次调用。模型名包含 openrouter 的 3 次均没有工具调用。日志中的响应中断和 HTTP 402 提供了选测依据，不能证明历史故障来自本次构造的异常帧。

对照 Java `OpenAiCompatibleProvider`、`StreamTransportAttempt` 和 `OpenRouterReasoning`。[流解析](../../crates/zk-llm/src/openai_compat.rs)遇到损坏的 JSON、错误的工具参数类型、同索引工具改名或换 ID 时停止生成，不让中间缺块的参数拼成可执行指令。保留正常心跳、空占位和用量尾帧。HTTP 200 流内的 402 保留错误分类。OpenRouter 的推理片段按原顺序传回同一提供商和模型，避免用展示文本重复拼接。[回环 HTTP 测试](../../crates/zk-llm/tests/provider_routing_wire.rs)覆盖损坏流、重发次数、合法占位和跨模型隔离。这里没有调用真实 OpenRouter 服务。

### 本轮实测

1. 独立工作区的 `rates.txt` 和 `src/rates.txt` 都含 `ZK_RATE_TARGET=65`，另有不同的第二行。要求只搜索 src，读取命中文件，再把 65 改成 68。仅开放 Grep、Read、Edit。首次本机转发未收到请求，隔离服务报告 `MODEL_RESPONSE_INTERRUPTED`，工具调用为零。将本机地址加入测试进程的 `NO_PROXY`，在全新临时目录重新验证，未改系统代理或生产配置。
2. 本机转发到 DeepSeek 官方接口，4 次生成均返回 HTTP 200 和 `[DONE]`，请求和响应的模型标识都是 `deepseek-flash`。数据库中 4 次生成均为 completed，用量完整，合计输入 17,382、输出 269 tokens。实际顺序为 Grep 指定 src，Read 和 Edit 都使用 `src/rates.txt`。逐字节检查确认只改了目标数字，保留 CRLF 和根目录同名文件。停止隔离服务再启动，检查快照关联到同会话助手消息，通过 HTTP 预览、确认恢复原始字节，列表中有原检查点和回退备份。只向模型发送合成任务。后续对畸形工具增量的补充修正使用回环测试复验。
3. 另用最终 Rust 二进制连接本机模拟接口，输入一条 Write 流。`function.arguments` 的中间段被替换为对象，跳过该帧会让前后两段恰好拼出可执行的 JSON。实际只发起一次模型请求，服务端事件为 `MODEL_RESPONSE_INTERRUPTED`。查 SQLite 得到 Write 调用 0 条、快照 0 条，磁盘上也未生成目标文件。
4. [查询与 WebSocket 集成测试](../../crates/zk-server/tests/query_stream.rs)用脚本模型触发同一批 Edit 和 Write。重开 SQLite 后只恢复所选文件。另一路在第二个文件被人工修改时提前停止，两份文件都不写，恢复到已知内容后可以重试。成功后保留会话并生成两份回退备份。
5. [浏览器测试](../../frontend/e2e/production-backend.spec.ts)用隔离 Rust 服务、真实 Chrome 和本机脚本模型执行 Read 与 Edit。直接在输入框键入 `/undo`、`/rewind` 再按 Enter，核对每条命令只发送一次。检查点按时间选取，勾选文件并预览，当前 19 字节、目标 7 字节，确认后显示已恢复。部分输入、输入法组合、提示命令和改键继续遵循原有提交限制。

复核时可使用以下入口。浏览器测试单独分配临时工作区，使用本地脚本模型，无需云密钥。

```sh
cargo test --locked --offline -p zk-server --test query_stream history_batch
cargo test --locked --offline -p zk-llm --test provider_routing_wire
cargo build --locked --offline -p zk-server --bin zk-server
server="$(cd "${CARGO_TARGET_DIR:-target}/debug" && pwd)/zk-server"
(cd frontend && ZK_E2E_SERVER_BINARY="$server" ./node_modules/.bin/playwright test --config playwright.production.config.ts -g 'keyboard undo')
```

### 追加复查的验证结果

- Rust 工作区按[同一过滤范围](2026-12-behavior-review.md)重跑，3,551 项通过、0 失败、18 忽略、36 过滤。已剔除环境变量用例在子进程中重复报告的 1 项通过和 444 项过滤。过滤范围避开生成 Git 历史的夹具。忽略项涉及额外在线服务、系统钥匙串、Python 分析服务、浏览器旅程与语言服务。前轮单独运行的忽略项未计入本轮通过数。
- 前端 187 个测试文件，1,693 项通过。最终二进制配合 Chrome 运行 30 项生产后端端到端测试全部通过。该套件关闭 Python 服务，模型使用脚本接口。SWE 工具测试 6 项通过，未运行公开榜单。
- Rust 格式、全目标全特性 Clippy、ESLint、TypeScript、Vite 构建、契约、源码清单和差异空白检查通过。前端构建有大分块提示，端到端测试中 Vite 提示 Monaco 依赖缺少 marked 的源码映射，编辑器用例通过。
- 对照源端代码、数据库、日志和 zkcode 原运行库的 5,746 个受保护文件，SHA256 和修改时间均未变化。源端 Git 工作区状态一致。没有向两个项目提交或推送。

### 证据边界

仅从助手消息未能匹配的 3,051 条快照，后续已[核对其子运行归属](2026-12-transport-review.md)，但不能将它们归入父会话的助手回合。其他云服务的真实多轮业务仍需独立验收。设备桥接、独立外部 worker、自动安装插件与专用发布服务继续按[已记录的取舍](2026-12-execution-review.md#保留的取舍)处理。

## 后续取证的起点

450 次 `internal_error` 根运行中，只有 15 次能关联到保留的可观测日志。对应模型失败事件中传输错误 9 条、HTTP 402 两条、响应中断两条、普通 error 两条。128 次 `deadline_exceeded` 子运行中也仅能关联 4 次。后续出现同类失败时优先保留同一请求的传输和终止时间线。本次未从有限样本推断剩余运行的原因，也未据此放宽超时或增加重试。

[追加传输审计](2026-12-transport-review.md)将应用日志与运行记录关联，找到 38 次有传输记录的内部错误根运行，其中 15 次可进一步对照模型失败事件。
