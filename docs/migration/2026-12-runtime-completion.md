# zkcode 运行时迁移与本地验收

2026-12-21，在 `main` 的本地工作区验证。Git 基点为 `8240930d3859`，结论包含基点之后已有和本轮新增的未提交改动。仅检出这个提交无法复现本次结果。

## 日常使用

- 聊天设置中打开「当前会话执行设置 → 每次任务时限」，可选 1 分钟、30 分钟、90 分钟和 6 小时，下一轮生效。普通任务默认 90 分钟。Query 请求可独立指定 `timeoutSeconds`。主机上限 `ZK_ROOT_TASK_DEADLINE_SECONDS` 默认 21600 秒，较短的显式时限优先。排队、审批和执行共用这段时间。
- 委派审查默认只读。后台 Agent 启动后，父任务可继续调查，交付前会核对必需的子任务结果。要协作编辑，主机需同时启用 Agent、写工具和 `ZK_SHARED_WORKSPACE_ENABLED`，并提供工作区租约。当前本机共享写开关仍关闭。只在隔离测试配置中打开了它。
- 需要启动临时网站时，Bash 显式传 `is_background: true`、`temporary_service: true`。用 VerifyJourney 的 `base_url` 访问该服务，省略 `start_command`。需要提交文件的命令、保存到工作区的浏览器截图及另起预览服务仍要取得写锁。可先停止临时服务再执行这些操作。
- 中断后在会话结果中打开「核对后继续」。先看子任务、清理状态、费用和检查点。按钮只填写草稿，手动发送按当前权限创建新请求。要限制写入须选「先做计划」。自动恢复只读报告另受 `ZK_AUTO_RESUME_SAFE_TASKS` 控制，默认关闭。
- 在工作台分别查看执行、文件、工程、网页运行检查和业务要求。核对候选证据后再逐项绑定。交付列表支持复制路径，本机桌面可定位已授权文件。移动访问可处理权限和提问类交互，证据结论为只读。

详见[运行时契约](../task-runtime-v4.md)、[配置](../configuration.md)和[移动访问](../mobile-access.md)。

## 32 项对照

| 编号 | 落地与边界 | 关键实现或测试 |
|---|---|---|
| 01–02 | 主任务上限 1024 轮，子 Agent 默认 30 分钟、100 轮。子任务受根任务绝对截止时间约束。有限的 Token 和费用预算扣除已消耗与已预留部分，给主任务保留 20%。末轮收尾保留部分成果。 | [预算](../../crates/zk-db/src/task_budget.rs) · [引擎回归](../../crates/zk-engine/tests/engine_flow.rs) |
| 03、13 | 区分依附关系、是否同步等待和是否为交付必需。只追加新的已持久化回执，保留压缩前缀、工具配对和纠正指令。封闭调度前检查未消费结果。取消后迟到回执不能唤醒父任务。 | [依赖重建](../../crates/zk-db/src/task_dependencies.rs) · [引擎](../../crates/zk-engine/src/engine.rs) · [父子联测](../../crates/zk-server/tests/production_runtime_roundtrip.rs) |
| 04 | 临时服务随父任务结束而回收，单个最长 600 秒，最多三个临时服务槽位。普通后台作业仍需交付。访问已有服务的浏览器检查保留授权与资源管理，免申请项目写锁。 | [Bash](../../crates/zk-tools/src/bash/background.rs) · [运行时](../../crates/zk-engine/src/task/runtime.rs) · [浏览器联测](../../crates/zk-server/tests/verify_journey_native.rs) |
| 05 | 注册时固定调用来源，区分对话、工程、外部和运行时调用。对话工具需配对回执，独立工程检查保留自己的终态与清理证据。 | [来源约束](../../crates/zk-db/migrations/V5__invocation_origin.sql) · [结果消费](../../crates/zk-db/src/task_runtime.rs) |
| 06 | 共享模式只接受 1–32 个具体相对文件，支持授权范围内的 Edit、Write。按父任务权限、角色、文件版本与租约复核。文件清单来自产物登记，正文或完整差异仍需读文件核对。 | [并发写入](../../crates/zk-server/tests/shared_workspace.rs) · [执行器](../../crates/zk-tools/src/executor.rs) |
| 07 | 工程检查前后取 Git 根目录、HEAD、索引、受检工作树文件、未跟踪文件及执行位。工作台读取和绑定时复查，变化后标为过期。单次采样预算 5 秒、256 MiB，列出排除计数。普通目录只有目录级标识。 | [工作树采样](../../crates/zk-server/src/api/verify_baseline.rs) · [真实目录检查](../../crates/zk-server/tests/verify_api.rs) |
| 08–10 | 主、子 Agent 在执行前核对整批工具参数、ID、终止事件和调用归属。异常批次不执行工具。达到轮数上限时已成功的工具保留成功状态。 | [批次处理](../../crates/zk-engine/src/tool_batch.rs) · [模型响应](../../crates/zk-engine/src/engine/generation.rs) |
| 11–12、20 | 备用模型重新检查窗口、图片、工具和推理能力。连接失败与已经有可见输出的断流走不同路径。只有可确认的用量可结算，重复尾块不叠加。 | [路由](../../crates/zk-llm/src/registry.rs) · [用量](../../crates/zk-llm/src/usage.rs) · [协议](../../crates/zk-llm/src/openai_compat.rs) |
| 14–15 | 用 13 种历史规模构造合成回归，检查多次压缩后用户纠正、失败记录、工具配对和原有摘要。新摘要请求读取当前渠道，同一次调用固定所属渠道。 | [压缩](../../crates/zk-engine/src/context/compact.rs) · [摘要渠道](../../crates/zk-server/src/auxiliary.rs) |
| 16 | 区分原请求、重启后的受限只读报告和用户新发起的请求。缺少写入回执时保留未知状态，禁止据此自动重放。 | [恢复判断](../../crates/zk-db/src/safe_recovery.rs) · [进程中断](../../crates/zk-server/tests/report_recovery_process.rs) · [核对草稿](../../frontend/src/components/session/ContinuationReview.tsx) |
| 17 | 64 KiB 内联，较长内容按不可变版本与 UTF-8 字节游标读取。超过 16 MiB 记录部分结果。区分页未读完与任务未完成，按权限显示 TaskOutput 可用性。 | [写入与分页](../../crates/zk-db/src/task_runtime.rs) · [Skill](../../crates/zk-server/src/skill/tool.rs) |
| 18–19 | 物理请求独立记账，按实际模型计价。区分会话、子树、本轮和未知或待结算的用量。测试中备用模型按其费率计 27,000 纳美元，保留原渠道失败记录。 | [会话用量](../../crates/zk-db/src/usage.rs) · [计价联测](../../crates/zk-engine/src/llm_summarizer_ledger_tests.rs) |
| 21–23 | HTTP 与浏览器证据按类型归类。工程、运行、交付和业务结论独立。候选匹配后核对任务树、证据版本与当前有效性，再由人绑定。200 响应只覆盖实际断言。 | [工作台](../../crates/zk-server/src/api/workbench.rs) · [验收要求](../../crates/zk-engine/src/acceptance_criteria.rs) · [联测](../../crates/zk-server/tests/workbench_api.rs) |
| 24 | 命令、标准输出及错误、证据与可展示元数据统一过滤已知敏感模式，使用虚构凭据测试。不能保证识别任意自定义秘密。 | [工程检查](../../crates/zk-server/src/api/verify.rs) |
| 25–26 | 临时交互按所属会话读取，失效返回 410。等待审批与兄弟提问分别处理，取消、超时与存储失败保留各自结果。 | [交互生命周期](../../crates/zk-server/tests/interaction_lifecycle.rs) · [一致性](../../crates/zk-server/tests/interaction_cas.rs) |
| 27 | 依据持久化来源识别子任务回执。保留用户输入的同名 XML、Markdown 与代码，快照和分叉保留来源边界。 | [历史恢复](../../crates/zk-db/tests/session_snapshot_history.rs) · [分叉](../../crates/zk-db/src/session_fork.rs) |
| 28–29 | 明示项目与全局记忆目标，隔离项目检索。MCP 描述、超时、端点和授权变化触发能力更新或旧连接失效。 | [记忆](../../crates/zk-db/src/memory.rs) · [MCP](../../crates/zk-mcp/src/manager.rs) |
| 30–31 | 文件可达性、变化和预览分开判断。本机定位核对会话与路径。移动网关只开放必要摘要与已有审批。 | [交付视图](../../frontend/src/components/session/DeliveryFiles.tsx) · [移动网关测试](../../scripts/mobile-access/verify.py) |
| 32 | 建立数据库反复打开、顺序翻页、真实 Chrome 首次恢复与刷新基线。复用现有显示分页和虚拟列表。WebSocket 绑定仍传完整历史。 | [SQLite 基准](../../crates/zk-db/tests/usage_scale.rs) · [浏览器基准](../../frontend/e2e/support/measure-history.mjs) |

## 十二个使用场景的证据范围

下表按实际验证方式归类。脚本模型固定返回事件，用于稳定复现错误、并发和边界条件。只有单列的 DeepSeek 用例请求了付费模型。

| 场景 | 本轮观测 |
|---|---|
| 1. 项目审查 | 生产装配下验证 4 个同步与 4 个后台 Agent 分组，父任务在子任务返回前执行独立读取。另测 12 个子任务的排队、执行、取消与重启。未逐条重放私人会话。 |
| 2. 并行开发 | 隔离工作区中两个 Agent 实际写入不同文件及编辑，验证越界拒绝、结果清单和父任务读回。未启用日常环境的共享写入。 |
| 3. 未提交代码 | 临时 Git 工作树以真实检查命令观察通过、修改后失败及旧证据过期。原项目不参与写入。 |
| 4. 临时网站 | 真实 Bash 持有工作区写锁，Python 与 Chromium 访问已有服务、点击并断言，回读工作台，确认进程结束和端口释放。并发委派与排队另由运行时测试覆盖。 |
| 5. 百轮以上 | 51、76、99、100 轮子 Agent 使用脚本模型和实际 Read，共 326 轮、322 次读取。13 种 106–443 轮的合成历史各压缩 10 次。覆盖结构、纠正与失败保留，未用真实模型连续执行 443 轮。 |
| 6. 超时 | 普通任务模拟已用 31 分钟，长任务模拟已用 5 小时 36 分钟，另测 60 秒。数据库中的原截止时间不变。短时实测涵盖排队、Hook、模型调用及 REST/SSE 超时。未连续运行 6 小时。 |
| 7. 追加纠正 | 压缩后两个后台回执与追加指令同场验证，核对摘要前缀、顺序与去重。修订要求后重新评估证据覆盖范围。 |
| 8. 局部失败 | 模拟子任务限额、渠道故障、超时及局部取消，核对保留的成功结果、失败原因和清理状态。 |
| 9. 限流降级 | 用受控传输和本地提供方模拟 429、5xx、断流、能力不匹配和不同价格。没有故意触发真实账号限流。 |
| 10. 服务重启 | 13 项独立进程测试覆盖竞争接管、回执缺失、原子回滚和二次中断等。写入前后及检查点边界另有数据库测试，未逐个时点物理断电。 |
| 11. 临时交互 | 隔离 SQLite 和实际路由验证提问、审批、失效、取消和超时。测试注入存储故障检查回滚与未确认状态。 |
| 12. 交付 | 真实服务和 Chrome 检查聊天、工作台、模型设置、消息恢复等，另用接口与组件用例核对文件、费用和验收。没有让同一个付费长任务贯穿全部子场景，未在实体手机或桌面 Finder 做人工验收。 |

## 测试记录

2026-12-21，Apple M5 Pro，Rust 1.97.1，Node 22.23.5。数据库、浏览器站点、模型调用与写入均用专门的验证环境。源端只读盘点采用[已有统计口径](2026-12-session-review.md)和源文件核对，未对原会话运行任务。

| 范围 | 结果 |
|---|---|
| Rust 常规测试 | 按 Cargo 目标分批，修复后以同一目标最后一次完整结果计。9 个库 2,598 项、139 个集成目标 1,101 项、服务二进制 2 项、文档 2 项，共 3,703 项通过。常规批次跳过 20 项。 |
| 显式启用的 Rust 验证 | 另跑真实 Python/Chromium 旅程 5 项、分析侧车 1 项、Release 数据库基准 1 项、官方 DeepSeek 1 项。最终旅程集较初次清点新增临时站点测试。未运行其余付费渠道、系统钥匙串及五种语言服务联测。 |
| 前端 | 189 个文件的 1,709 项测试通过。ESLint、TypeScript、Vite 构建通过。Vite 仍提示部分压缩后分块超过 1,000 kB。 |
| 浏览器与移动访问 | 真实 Rust 后端和脚本模型的 30 项浏览器测试在调试版与 Release 版分别通过。另有真实 Python 分析 4 项和本机 Caddy 网关 7 项通过。分析套件关闭创建 Git 提交的夹具。开发服务有 Monaco 源映射提示。 |
| Python 和契约 | Python 服务 412 项通过、19 条警告，迁移脚本 15 项通过。Rust 格式、严格 Clippy、运行时契约生成检查、项目契约检查、Git 差异空白检查通过。 |
| 官方模型 | [受限用例](../../crates/zk-engine/tests/deepseek_live.rs)请求 `https://api.deepseek.com/v1` 的 `deepseek-flash`。两次 HTTP 200，输入/输出分别为 311/38 和 363/2，共 714 Token。一次 Echo，最终输出 `ZK42`，用量完整，终态 `modelFinished`。仅确认该别名的本次表现，未核实服务商内部版本。 |
| 源端盘点 | 4,579 个 HEAD 路径，17 项本地变化，核对范围 4,587 个路径、236 组。Spring 137 条、Axum 193 条，129 条方法和路径重合。8 条差异中记忆接口 3 条与工程检查 1 条改用当前契约，删除确认 1 条沿用本地流程，OSS 3 条暂缓。见[逐路由对照](2026-12-execution-review.md)。 |

### 大会话基线

静态前端与 Release 后端，Chrome 本机回环，临时数据库。每轮两条约 500 字符的合成纯文本。计时从页面导航开始，记录收到恢复帧与末条消息可见的时点。对打开、刷新两次返回的所有消息逐条核对顺序与 ID。

| 轮数 | 消息数 | 恢复帧字节 | 首次收帧 / 可见（ms） | 刷新收帧 / 可见（ms） |
|---:|---:|---:|---:|---:|
| 100 | 200 | 129,266 | 240 / 523 | 151 / 440 |
| 200 | 400 | 257,766 | 228 / 515 | 131 / 411 |
| 443 | 886 | 570,021 | 230 / 509 | 148 / 429 |
| 5,000 | 10,000 | 6,443,770 | 318 / 583 | 231 / 496 |

SQLite 独立测量在 100、1,000、4,379、10,000 条四种规模各重开三次。10,000 条时首 100 条页面约 0.25–0.28 ms，遍历全部页面 29.09–30.37 ms，完整数据库恢复 16.07–17.57 ms。两个基准使用各自的合成数据，数据库时间和浏览器时间不可相加。

这里保留完整的绑定快照，历史分页接口与浏览器首帧是两条路径。当前数据不足以证明任意大小图文会话和数小时驻留时的内存上界。若后续大图文会话出现明显卡顿，应先测帧大小、首屏和内存，再评估快照游标与增量加载，保持实时事件和历史消息的一致性。

## 复核入口

以下从仓库根目录运行。需要已装前端依赖、Chrome 和按项目锁文件准备的 Python 环境。Python 环境变量应为可用解释器的绝对路径，旅程测试另需对应版本的 Playwright Chromium。默认命令不执行付费模型用例。

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --locked --lib
cargo test --locked -p zk-engine --test engine_flow
cargo test --locked -p zk-server --test shared_workspace --test production_runtime_roundtrip --test report_recovery_process
cargo test --locked -p zk-server --test query_stream --test interaction_cas --test interaction_lifecycle --test verify_api --test workbench_api
cargo test --locked -p zk-server --test verify_journey_native -- --ignored --test-threads=1
cargo test --locked -p zk-server --test code_analysis_api rust_analysis_crosses_the_real_sidecar_and_worker_boundary -- --ignored
cargo test --release --locked -p zk-db --test usage_scale -- --ignored --nocapture
cargo build --release --locked -p zk-server
export ZK_E2E_SERVER_BINARY="$PWD/target/release/zk-server"
(cd frontend && npm run lint && npm run test:run -- --maxWorkers=3 && npm run build)
node frontend/e2e/support/measure-history.mjs frontend/dist
(cd frontend && npm run test:e2e:production)
(cd frontend && ZK_ANALYSIS_E2E_NO_GIT=1 npm run test:e2e:analysis)
python3 -B scripts/mobile-access/verify.py --server-bin "$ZK_E2E_SERVER_BINARY"
(cd python-service && "$ZK_ANALYSIS_TEST_PYTHON" -B -m pytest -p no:cacheprovider -q)
"$ZK_ANALYSIS_TEST_PYTHON" -B -m pytest -p no:cacheprovider -q scripts/migration
python3 -B scripts/contracts/generate_task_runtime.py --check
scripts/parity/check-contracts.sh
python3 -B scripts/migration/audit-current-tree.py --source ../zhikuncode --check
python3 -B scripts/migration/audit-http-bindings.py --source ../zhikuncode
```

上面列的是主要复核入口。完整集成集可按 `cargo metadata --no-deps --format-version 1` 中的包名与测试目标分组执行 `cargo test --locked -p 包名 --test 目标名`，另跑二进制和文档测试。当前机器按磁盘空间分批编译，未将重复执行计入通过数。

本次没有移植 Java 线程池、旧数据库兼容层、自动提交发布、外部 Worker、递归代理、动态安装插件或专用云存储。现有工作区的本机配置、原始运行库及源端数据保持原样。
