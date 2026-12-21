# 2026 年 12 月主线能力迁移与核验

本文记录上一阶段的范围和测试。后续涉及工具实际执行、活动恢复、记忆、Rust 代码分析及 Python 服务的变更见[执行链路复查与实测](2026-12-execution-review.md)。

复核时间为 2026-12-19 至 2026-12-20。目标基线是 zkcode `8240930d38590cdbd4f72d75d806f23e5d834cec`。来源为 [ZhikunCode](https://github.com/zhikunqingtao/zhikuncode/tree/d506c32c9a19ae2c44380ae77828f51037b177eb) 的 main 快照，以及下文单列的本地用量改动。本文描述该基线上的本地工作区，不引用尚未产生的提交。

后续按完整目录清点、沿执行路径复核的结果见[全树复查与行为验证](2026-12-behavior-review.md)。下文保留首次增量核对时的范围与测试记录。

## 如何核对范围

前序对照见[固定目标与能力边界](full-alignment.md)、[路径台账](upstream-path-coverage.json)、[单一工作台](development-workbench-only.md)和[10 月主线补齐](2026-10-main-theme-sync.md)。这些记录保留各自时间点的验证结果。此次重新核对接口、工具和命令，增量从 10 月记录末端接续，覆盖 53 个提交、246 个净变动路径。下表按最终行为归组，每个短提交号只出现一次。上游中间版本有升级、合并和回退，以最终目录和可执行行为为准。

[逐文件对照表](2026-12-paths.tsv)按来源和路径检索，分别列出 main 的 246 行和源目录本地变动的 17 行。两个范围可能涉及同一路径。表中“适配”“更新”“对照”标明核对方向和 zkcode 入口，“保留在源仓”说明取舍。15 份本地后端文件附 SHA256，便于区分未提交版本。表内路径用于追踪实现，具体行为以对应测试和下方说明为准。

```sh
git -C ../zhikuncode log --format='%h %s' 81b1363e..d506c32c
git -C ../zhikuncode diff --name-status 81b1363e..d506c32c
git -C ../zhikuncode status --short --untracked-files=all
```

| 主题 | 来源提交 | 在 zkcode 的落点和取舍 |
| --- | --- | --- |
| 型号与渠道 | `129bb8fc` `0caabf29` `857c7ea5` `8a81a85c` `e2636dda` `27b37ebc` `516a099f` `cb1ea878` `64fdef64` `f3a98d7b` `72cd75fe` `96e19d30` | [模型层](../../crates/zk-llm/src)统一注册和解析。覆盖直连 Astra、MiniMax 订阅与按量、百炼、Kimi、OpenRouter 与 ZenMux。渠道决定图文格式、缓存前缀、思考参数和续传状态。只展示当前有效目录，参阅[型号表](../configuration.md#模型目录与渠道)。 |
| 流式协议与重试 | `aa71e4fb` `161eb13e` `bfcdc794` `4d0e7fd7` | [请求体发送](../../crates/zk-llm/src/generation_transport.rs)、[Chat 流](../../crates/zk-llm/src/openai_compat.rs)和[Claude 续传](../../crates/zk-llm/src/zenmux_claude.rs)。对不确定是否送达的请求避免自动重放，保留类型化故障原因。OpenRouter 必须收到完整结束标记。 |
| 用量、费用与速度 | `d506c32c` `26a17f81` `5b47677a` | [请求账本](../../crates/zk-engine/src/llm_ledger)、[SQLite 聚合](../../crates/zk-db/src/usage.rs)、[会话用量面板](../../frontend/src/components/status/UsageSummary.tsx)。分开统计对话上下文和实际消耗。单条消息在历史、WS 和导出中保留缓存数据。 |
| 多工具、断线与压缩 | `74c2c5fd` `ae9b954b` `20d4f45f` `83b004be` | [运行引擎](../../crates/zk-engine/src/engine.rs)与[上下文处理](../../crates/zk-engine/src/context)按调用 ID 回填，按提交快照恢复可见尾部。缺失结果只在模型上下文中标记未知，重复和孤立结果拒绝混配。根据明确的上下文溢出缩小本轮预算。 |
| 工具执行 | `68a5bf58` | [工具实现](../../crates/zk-tools/src)保留受限的输出尾部、UTF-8 边界、Grep 和等待参数校验、旅程验证。工具失败按原因计数，权限拒绝和同批连带取消不放大为重复故障。 |
| MCP 与协调 | `023323bb` `5abc5319` `40dbb8c3` `98e4a091` `5847939b` | [MCP 管理](../../crates/zk-mcp/src)按服务器和连接代次维护工具归属。旧连接收尾不能撤下新连接发布的工具，能力开关限制实际可用范围。隔离测试密钥与注册表。保留上游回退后的委派边界。 |
| 提示与验收 | `36867065` `3cfbe2f8` `c80b9a4e` `ca5f7ca5` `b790861a` `535eebe5` `fdf345bb` `4e46b8bf` | [系统提示](../../crates/zk-engine/src/system_prompt.rs)统一授权、证据和验收要求。[运行记录](../../crates/zk-db/src/run.rs)只为持久运行记录首次有效系统提示的截短摘要，避免复制正文，不覆盖后续状态。 |
| 记忆 | `92d5a96a` | [记忆存储与并发编辑](../../frontend/src/store/memoryStore.ts)结合 [Rust 端版本校验](../../crates/zk-server/src/api/memory.rs)。处理刷新、并发保存、超时和 UTF-8 字节限制。保持作用域隔离，沿用 SQLite 权威数据。 |
| 技能 | `4e0fabe2` `3f291278` | [内置技能](../../crates/zk-server/resources/skills/bundled)和执行路径同时保留补充要求、命令参数、工具限制与提交授权。 |
| 联网检索 | `50994600` | 在[现有搜索接口](../../crates/zk-tools/src/web_search.rs)下增加 [DeepSeek Search](../../crates/zk-server/src/deepseek_search.rs)，保留 SearXNG 和 MCP。域名过滤进入请求并复核返回链接。显式选择付费渠道，自定义地址要求独立凭据。 |
| 个人设备入口 | `cb352094` | [本机网关与验证](../../scripts/mobile-access)按原生 REST、WebSocket 和本地访问令牌设计，限定回环地址，外层使用个人加密转发。[操作步骤](../mobile-access.md)列出依赖和访问范围。 |
| 交互与主题 | `8c416cdc` `5865df59` | 桌面模型选择器与工作台主题一致。空状态标题及对应字形与上游一致。设置页选择模型使用当前会话真实状态。 |
| 专属发布链 | `8950679a` `4becfcc8` `b8ff5083` `5d008836` `7ae20634` | 沿用既有部署边界。未引入 Meoo CLI、OSS 发布、上传限额和凭据管理，也不显示依赖缺失的发布命令。 |
| 文档与展示 | `336fe905` `097a997d` `3b8d97a2` `4f53904a` | [配置](../configuration.md)、[隐私](../data-and-privacy.md)和[排障](../troubleshooting.md)按当前实际接口编写。原项目的产品截图、客户案例、部署页面及 Java 启动方式留在来源仓。 |

## 本地源改动及全量交叉检查

- 源目录另有 7 个已跟踪文件的本地修改和 8 个新增后端文件。涉及 QueryEngine、Usage、RunControlService、RunTracker、SessionRepository、价格表、V028、UsageController、UsageSummaryRepository 及对应测试。它们不属于上述 Git 快照。Rust 通过[请求度量字段](../../crates/zk-db/migrations/V3__llm_usage_metrics.sql)和[会话接口](../../crates/zk-server/src/api/run.rs)实现归属，价格快照随源码构建。不引入历史金额推算。额外两份 decision-model 图片与文字未发现产品运行依赖，留在原处。
- 复核入口时补齐 `light`、`standard`、`premium`。先查注册型号，再按环境和配置解析别名，缺省回到有效默认模型。聊天、Query、技能和子任务共用解析规则。参见[模型配置](../configuration.md#模型目录与渠道)。
- [分析命令](../../crates/zk-server/src/command/builtin/analysis.rs)提供 `/blame`、`/symbols`、`/bug-hunter`、`/security-scan`、`/pr-review`、`/explain`。搜索别名复用代码检索。前端从服务端读取提示型命令并先填草稿，执行经正常权限、工作区和预算校验。审查命令不自动创建 PR。
- 核对旧控制器时，路径的主要差异为记忆入口重命名、OSS 与配套探测、固定删除码和旧版校验路径。接口核对以[REST 合同](../parity/rest-contract.json)、[工具合同](../parity/tool-contract.json)和实际测试为准。路径相同只能证明存在入口。
- 前端沿用 React，运行编排、会话、持久化和供应商通信由 Rust 负责。此次增量没有 Python 服务代码变化。未引入 Spring、JVM 服务、STOMP 中转、Java 插件或并行的文件记忆写入器。保留单一开发工作台、现有审批和本地会话边界。

## 重要设计决定

1. 实际请求和显示消息分开记录。重试、摘要、子任务可能消耗资源而不产生新对话消息。单条消息快照只用于展示，不能用它改写预算或重复计费。金额保留在实际模型请求上，单条消息不再复制一套可能与重试、实际路由或多次请求冲突的价格。未知的缓存命中、速度或价格保留未知，已报告的零单独记录。人民币估价和美元预算的来源见[统计口径](../configuration.md#用量与费用)。
2. 已出现可见增量后遇到异常结束，保留到达的可见文本和失败状态。未完成工具参数、私有推理和虚构成功结果不追加到正文。重连读取已提交事件。收到明确的上下文溢出才收紧恢复预算，普通限流和附件大小错误分别处理。
3. 聊天汇总限定当前会话。跨会话汇总通过[管理员入口](../configuration.md#管理员端点)单独授权，只统计持久会话，手机网关不转发该入口。手机访问沿用个人回环网关，不自动创建隧道或开启公网监听。模型密钥、搜索专用凭据和网关认证分别控制。

## 本轮本地验收

| 范围 | 核验结果 |
| --- | --- |
| Rust | 工作区离线测试 3459 通过、0 失败、17 项默认忽略。引擎关闭默认特性另跑 745 项通过。全工作区格式、全目标全特性 Clippy 严格检查通过。 |
| React 与浏览器 | TypeScript、两套端到端类型检查、Lint、1578 项单测及生产构建通过。Chrome 运行 28 项生产端到端测试，覆盖中断恢复、命令草稿、用量回读和 1024、1280、1440 像素宽度下的页头。主题 24 个场景共 16872 项断言，Jelly 交互 42 个场景通过。 |
| Python 与工具链 | Python 3.12 服务 404 项通过，覆盖率 77.03%，9 条警告。开发脚本 97 项、手机网关 6 项通过。网关在本机使用 Caddy 和隔离服务验证。 |
| 独立联测 | 对默认忽略的 5 项另行实测。4 项以同份 Rust 测试源码、临时 Python 环境、本机 Chrome 和 FFmpeg 验证网页操作、取消、超时与重启恢复。另 1 项在真实 TypeScript、Python、Rust、Go、Java 语言服务上验证符号查询与资源释放。 |

各组有重叠，不合并计数。生产端到端测试使用本机 Rust 服务及可控的模型响应，未连接真实付费模型。该组关闭 Python 探测服务，浏览器联测另行执行。生产构建仍有大分块提示，浏览器报告 Monaco 依赖的源映射缺失。语言服务在经由系统别名的临时路径上曾出现 TypeScript 断连，使用规范化的临时路径后通过，其他自定义路径仍需按环境确认。

### 需要环境才能验证的部分

- 未调用付费模型、真实搜索和外部 MCP，未操作系统钥匙串。模型权限、上游限额、渠道计价和最终账单取决于账号。用量面板展示按已登记价格计算的估值。
- 未用个人手机和实际远程隧道验收。未运行会在测试仓库产生提交的分析端到端及 Git 专项场景。未进行完整发行打包和发布审计。
