# ZhikunCode 执行链路复查与实测

后续实测见[真实会话、工具执行与恢复复查](2026-12-session-review.md)，包含只读统计、批量执行与文件读写的复现方法和验证范围。

2026-12-20 在 zkcode 主线 `8240930d38590cdbd4f72d75d806f23e5d834cec` 的本地工作区继续核对。来源为 [ZhikunCode Java 源码](https://github.com/zhikunqingtao/zhikuncode/tree/d506c32c9a19ae2c44380ae77828f51037b177eb/backend/src/main/java/com/aicodeassistant)和[本地文件清单](2026-12-source-inventory.json)。下文 Java 路径从 `com/aicodeassistant` 算起。两个仓库沿用已有本地改动。

## 如何复核

从 zkcode 根目录执行下列只读检查。第一项核对源树清单和摘要。第二项按 HTTP 方法及路径模板比较 Spring 注解和 Axum 主路由，追加 `--all` 可列出匹配项。第三项检查现有契约。

```sh
python3 -B scripts/migration/audit-current-tree.py --source ../zhikuncode --check
python3 -B scripts/migration/audit-http-bindings.py --source ../zhikuncode
./scripts/parity/check-contracts.sh
```

清单覆盖 4,587 条路径、236 组，含 4,579 个受版本管理文件、8 个新增源文件。7 个本地修改以工作区内容为准，另两份 decision-model 资料仅登记状态。清单用于确定复查范围。下列关键链路另行检查了调用方、实际执行、持久化、恢复和负例。未对每个文件做逐行等价证明。

[路由检查脚本](../../scripts/migration/audit-http-bindings.py)识别出 Spring 137 项、Axum 193 项，129 项方法和路径相同。它会归一化路径参数名，未覆盖动态注册、隐式方法、消息协议、请求体和鉴权。下表涵盖源端其余 8 项。

| 源端 HTTP 入口 | 项数 | 处理 |
| --- | ---: | --- |
| `GET`、`PUT /api/memory/file` | 2 | 使用 `GET`、`PUT /api/memory/document`，按 SQLite 修订号处理并发修改 |
| `PUT /api/memory/file/entries` | 1 | 使用 `PUT /api/memory/document/entries`，保持单一写入路径 |
| `POST /api/verify/legacy-checks` | 1 | 在 `POST /api/verify/run-checks` 提交带 Run 和具体检查类型的请求，旧请求体未保留 |
| `GET /api/config/delete-confirm` | 1 | 源端查询固定删除码开关，沿用 zkcode 当前会话操作与确认方式 |
| `GET /api/oss/status`、`POST /api/oss/clipboard-images`、`POST /api/oss/local-files` | 3 | 暂缓外部 OSS 发布。需要明确存储归属、访问范围和凭据管理，现有本地引用不会替用户上传文件 |

## 沿实际使用路径核对

### 会话工具范围和子任务

源端 `controller/ToolController.java` 与 `tool/ToolSessionState.java` 维护会话工具开关。原有列表能显示禁用状态，执行侧仍可能取得完整工具目录。

1. 在[会话工具开关](../../frontend/src/components/settings/SessionToolControls.tsx)中禁用 Bash，等待服务端读回，再用 `/allowed-tools` 检查名称。`/permissions` 单独查看权限。后端重启会清除会话级开关。
2. 在该会话新建任务。[入口](../../crates/zk-server/src/engine_bridge.rs)将该会话禁用项并入任务工具上限，[引擎](../../crates/zk-engine/src/engine.rs)在模型请求和实际调用阶段限制范围，子任务不能放宽。再次启用只影响后续新任务。
3. [运行时目录](../../crates/zk-engine/src/run_tool_scopes.rs)限制缺少现场状态时的恢复。临时任务和 MCP 入口不得改用宿主全量工具。普通持久任务也必须能确认既有上限。会话断言冲突时拒绝请求。
4. 在同一会话尝试通过项目检查调用已禁用的 Bash，确认受限。换到另一会话核对隔离。见[工具策略集成测试](../../crates/zk-server/tests/session_tool_policy.rs)和[任务上限测试](../../crates/zk-engine/tests/tool_ceiling.rs)。

MCP 设置页按服务区分同名能力和提示，处理服务切换后的迟到响应、错误以及加载状态。参阅[能力目录](../../frontend/src/components/mcp/capabilityCatalog.ts)、[提示页](../../frontend/src/components/settings/PromptsTab.tsx)和[服务状态测试](../../frontend/src/store/__tests__/mcpServiceStore.test.ts)。

### 工具记录、人工审查与项目检查

源端 `websocket/WebSocketController.java` 和 `service/ActivityRepository.java` 接收并保存活动。此前 Rust 能解析部分旧消息，但恢复快照缺活动，原始行还可能混入内部状态。现在由[数据库投影](../../crates/zk-db/src/activity.rs)联结会话、根任务、Run 和真实终态调用，[会话恢复](../../crates/zk-server/src/ws/restore.rs)与[分页接口](../../crates/zk-server/src/api/activity.rs)使用同一口径。

- 在持久根聊天完成一次 Read，重载后查看活动面板。工具摘要与状态可恢复。只读调用不计文件改动，子任务、临时会话、MCP 根会话、内部运行范围和待定调用不混入。历史摘要不回放原输入、输出或命令。
- 活动按 Run 和工具调用标识区分。默认每页 50 条，继续加载使用终态时间与调用 ID 排序。测试覆盖 52 条同时间记录、翻页前插入新记录及跨会话访问。
- 用户点击批准或拒绝时，`PUT /api/sessions/{id}/activities/{activityId}/decision` 核对归属后单独保存审查意见。界面等待对应回执，已审查项跳过批量处理。低风险提示只用于展示。批准不会授予工具权限，拒绝也不会撤销已执行操作。
- 源端 `controller/VerifyController.java` 和 `tool/verify/VerifyJourneyTool.java` 分别提供工程检查和旅程验证。现在在符合条件的活动中点「运行类型与静态检查」，[前端](../../frontend/src/api/activityApi.ts)明确提交会话、Run、typecheck 和 lint。[服务端](../../crates/zk-server/src/api/verify.rs)沿用 Bash 授权，可能执行项目代码，检查的是当前工作区。绑定会话、恢复和查看历史均不会自动重跑。
- 未授权、授权未确认、执行回执不完整各有独立错误。取消、退出码缺失或清理未确认时，不推断机器结论。[活动详情](../../frontend/src/components/apos/ActivityCardL2.tsx)分别显示单项结果、整组证据、资源清理和人工意见。打开证据时再次核验归属。

验证入口为[历史与审查](../../crates/zk-server/tests/migration_api.rs)、[混合结果与证据](../../crates/zk-server/tests/verify_api.rs)、[缺少有效观察](../../crates/zk-server/tests/verify_unobserved.rs)、[风险事件测试](../../frontend/src/hooks/useAPOSInitialization.test.tsx)和[浏览器回归](../../frontend/e2e/production-backend.spec.ts)。

### 项目记忆与中断恢复

- 参考 `prompt/EffectiveSystemPromptBuilder.java` 和 `prompt/MemoryPromptService.java`。[配置](../configuration.md#个人偏好和项目记忆)默认关闭全局偏好。显式开启后，符合条件的持久根聊天才能选用全局 USER 条目。项目记忆优先，共享提示预算。个人偏好在本地排序，选中内容随主模型请求发送，不参与辅助模型重排。[检查点](../../crates/zk-engine/src/context_checkpoint.rs)移除系统提示中的偏好段并标明不能完整还原。覆盖删除、工具禁用及作用域隔离，见[检索](../../crates/zk-engine/src/memory_retrieval.rs)和[引擎测试](../../crates/zk-engine/tests/engine_flow.rs)。
- 参考 `tool/agent/SubAgentExecutor.java`。[子代理](../../crates/zk-engine/src/agent/executor.rs)补充任务归属、权限和证据要求。[任务运行时](../../crates/zk-engine/src/task/runtime.rs)只从归属和停止原因吻合的子任务超时检查点取回可用的末条助手回答，保留 `TIMEOUT` 和未完成状态。取消、错误归属和不完整证据均不得触发重放。

### Rust 项目分析与日常入口

- 参考 `controller/CodePathController.java` 和 `tool/impl/CodeIntelTool.java`。从 React 分析面板经过 [Rust 会话授权](../../crates/zk-server/src/api/code_analysis.rs)、Python UDS、[静态调用图](../../python-service/src/analyzers/rust_graph.py)和[复杂度分析](../../python-service/src/services/complexity_analyzer.py)到前端呈现。覆盖 Rust 函数、直接注册的 Axum 路由、可解析的跨文件调用、调用路径、流程图、时序图及影响分析。支持 UTF-8、单文件和测试文件筛选。项目复杂度最多处理 500 个文件，超出显示截断。
- 复杂度用于筛选值得审查的代码。存在同名歧义时保留未知，宏展开、动态分派、嵌套路由前缀和任意跨 crate 解析没有完整覆盖。参阅[Python 测试](../../python-service/tests/test_rust_analysis.py)、[真实侧车测试](../../crates/zk-server/tests/code_analysis_api.rs)和[浏览器分析测试](../../frontend/e2e/analysis-backend.spec.ts)。
- 参考 `controller/FileController.java`。[文件引用入口](../../frontend/src/components/input/PromptInput/useLocalFileReference.ts)点击时探测 `GET /api/files/reference-capability`，可用结果短暂缓存 30 秒。[原生选择器](../../crates/zk-server/src/api/file.rs)实际调用仍核验直连桌面和转发标记。取消时保留草稿。
- `/snap`、`/snapshot` 和 `/browser-snapshot` 共用[语义快照](../../crates/zk-server/src/command/builtin/browser_snapshot.rs)，保留 CSS 选择器中的引号，不采集截图。`/review` 使用[有范围的审查提示](../../crates/zk-server/src/command/builtin/git_review.rs)，涵盖 API、并发、恢复与测试。`/skill review` 仍是独立技能。

## 验证记录

| 范围 | 实测与边界 |
| --- | --- |
| Rust 工作区 | 3,499 项通过，0 失败，18 项默认忽略，36 项过滤。沿用[上轮列出的 Git 测试过滤参数](2026-12-behavior-review.md)，避免会创建提交的夹具。格式和全目标、全特性 Clippy 警告检查通过 |
| Rust 另测 | 18 项中另跑 6 项。5 种真实语言服务合计 1 项，真实 UDS 分析 1 项，另外用临时 Cargo 测试入口运行原有 4 项旅程用例，覆盖浏览器和 HTTP 证据、取消、超时、临时会话及重启恢复。使用本机 Chrome 和 FFmpeg。其余 12 项涉及在线服务或系统钥匙串 |
| Python | 390 项通过，19 项取消选择，19 条警告。另排除 `tests/test_real_git_enhanced.py`，过滤 `-k 'not git'` |
| 前端 | 187 个测试文件、1,671 项通过。ESLint、TypeScript、两套端到端类型检查、生产构建通过。Vite 提醒部分压缩后代码块大于 1,000 kB |
| 浏览器 | 生产链路 29/29 通过，分析链路 4/4 通过。后者用 `ZK_ANALYSIS_E2E_NO_GIT=1` 排除需创建提交的 Git 夹具。开发服务报告 Monaco 依赖缺少一份 source map，编辑器主题用例通过 |
| 补充 | 来源清单、HTTP 对照、契约、6 项 SWE 脚本测试及 10 项环境脚本测试通过。未运行真实 SWE-bench 付费评测 |

本轮没有开通或更改外部服务。线上模型计费、真实第三方 MCP/OAuth 服务、系统钥匙串和 macOS 文件选择器的人工交互未实测。浏览器生产测试使用真实 Rust 服务和本机可控模型响应。分析测试使用真实 Python 服务。

## 保留的取舍

保持[单一开发工作台](development-workbench-only.md)。Java SPI、STOMP 中转、旧文件记忆写入和兼容检查接口不另建第二套实现。`InfoHelpCommands.btw` 的提示未证明可并行插话，压缩分支中的日志也无法证明具备历史分叉恢复能力。`ConditionalCommands.ultrareview` 中有用的审查维度已合入现有入口。旧设备桥接、独立外部 worker、自动安装插件以及 Meoo、OSS、FlyAI 专用发布暂缓，涉及独立的设备信任、执行隔离或外部发布授权。后续如要实施，应先确定授权主体、撤销路径和能复现的验证环境。
