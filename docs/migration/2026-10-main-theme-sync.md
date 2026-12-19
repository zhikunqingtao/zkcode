# 10 月主线主题与执行可靠性迁移记录

本文保留 2026-10-12 的迁移范围与当时的测试结果。配套 JSON 中的文件、散列、构建标识和验证数据均属于当日快照。后续代码变更和本文修订不在原清单中。

目标基线为 `zkcode main@03c19f1843309bd925347dd877c5900d8587ec5c`，源区间为 `zhikuncode 053adf90..81b1363e`，涵盖三次主线提交。

## 2026-12-19 复核与修正

| 问题 | 当前实现与复测位置 |
|---|---|
| v4 根回复与工具展示 | `dispatch.ts` 区分根任务和子任务，`messageStore.ts` 按 Run 和工具调用 ID 复用已保存的助手消息段。同一次调用只展示一次，后续流式正文另起一段。 |
| 刷新与重连 | 快照只从 `invocation_kind=tool` 的活动调用恢复工具。恢复时跳过快照已覆盖的会话事件，后续增量继续展示。上一轮迟到的完成或错误事件不会结束正在输出的新回复。 |
| 并发提交与断流 | 同一会话忙时，服务端只向提交方返回 `query_busy`，该标签页重新同步会话，不重发问题。收到终止错误后，界面可暂时显示已收到的文字。最终以 `message_complete.committedMessages` 或重新绑定后的快照为准，未写入历史的片段不会保留。回归见 `MessageList.test.tsx`、`dispatch.test.ts` 和 `theme-effects.spec.ts`。 |
| Galaxy 与 Spider 读不到分区增量 | `theme/runtime/observer.ts` 按当前 Run 订阅，Galaxy 用同一 Run 的正文进入 compose。Chrome 慢速用例用本机脚本服务发出 14 段文字，检查中途显示、完成及刷新后无重复。 |
| 恢复后 Edit 结果未正确关联 | 恢复时优先复用已有助手段，活动工具按分区和调用 ID 关联。Galaxy 的 `controller.test.ts` 验证同名子任务隔离和结构化差异只触发一次。 |
| 跟随系统时图表颜色过期 | `MermaidBlock.tsx` 监听系统明暗变化，缓存区分主题、实际明暗、强调色和图表源码。Chrome 用例核对实际 SVG 节点颜色。 |
| 中断可能触发第二次生成 | Chat Completions 在有效 `finish_reason` 前结束或发生发送后网络中断时返回不可重试的流错误。`provider_routing_wire.rs` 检查仅用量、空白结束原因、提前 DONE、EOF 及响应体截断。连接建立失败和可重试 HTTP 状态仍走原有预算控制。 |
| 全局降级链出现失效型号 | `registry.rs` 在有目录时拒绝无归属的主模型、跳过失效的全局候选。单一无目录网关继续支持自定义模型和全局降级链。显式备用模型仍须注册。 |

本次检查使用隔离工作目录、本机模拟供应商和临时数据库。模型变更见 [Kimi 历史验证与当前复测说明](kimi-k31-pro-validation-20261024.md)。可用 `cargo test --locked -p zk-llm` 复测协议与路由，在 `frontend` 下用 `npm run test:run` 和 `npm run test:e2e:production` 复测组件与浏览器。

本次 Rust 测试共通过 460 项，包括 `zk-llm` 270 项、`zk-server` 96 项、`zk-engine` 91 项、`zk-db` 3 项。前端 174 个文件中的 1,557 项测试和 26 项 Chrome 端到端测试通过。浏览器用例使用真实 Rust 后端和本机模拟模型，其中 4 项覆盖工具展示、刷新续显、双标签并发提交和跨轮次重连。未运行 10 项需要真实供应商的测试，也未运行服务端全套测试。

## 2026-10-12 原始能力映射

| 源提交 | 能力 | 处理与生产入口 | 验证 |
|---|---|---|---|
| `08dea03d` | 配置广播与选择器 | 已迁移。`broadcastMiddleware` 合并状态，保留 action 与本地字段；ThemePicker 保留 system、选中语义与固定色板说明。 | 真实 ConfigStore 红／绿反例、真实双标签页操作、持久偏好。 |
| `08dea03d` | Spider 静态与完整动效 | 已迁移。App → SpiderFxLayer → renderer；CSS、Monaco、ANSI、Mermaid、图表、锚点与文字副本均接线。 | 源专项、默认关闭、系统 reduce、真实 WebGL、上下文丢失、资源释放、桌面／窄屏。 |
| `0f9e7af1` | Galaxy 静态与动效 | App → GalaxyFxLayer → controller／scene，包含文件星点、工具轨迹和消息锚点。 | 当时覆盖 Rust Read 与本机脚本供应商失败、静默恢复和浏览器回归。分区回复的流式展示见后续修正。 |
| `08dea03d` / `0f9e7af1` | 设置与动效配置 | Rust 产品适配。保留现有完整 SettingsPanel，经 ThemePicker 与移动导航增加各一个开关；`spiderFx.enabled`、`galaxyFx.enabled` 默认 false。 | 启用偏好持久；关闭或系统 reduce 不导入图形代码、不创建 observer／RAF；reduce 不改用户开关。 |
| `08dea03d` / `0f9e7af1` | 任务动效观察 | Rust 适配。`theme/runtime` 仅观察 Store 和已有 Run REST；schema 2 `tool_started`、schema 4 `ws_tool_result.data.result`、Verify `tool_finished`、真实任务结果。 | 56 项契约回归及真实 Rust E2E；等待、部分完成、清理、取消未确认、乱序／重复、代次、恢复、409。 |
| `81b1363e` | OpenAI 兼容流尾标记 | Rust 适配。`registry` 私有物理调用身份作用域；`openai_compat` 有界尾部观察，不变更请求、事件、账本或重试。 | 合法 DONE／EOF、跨 chunk、内部／尾随空白、负例、并发与重试 ID、日志失败不改变业务事件。 |
| `81b1363e` | 执行器竞态与结果发布 | 已有 Rust 等价实现。保留 TaskRuntime、受管 executor、准入／取消、panic 结算和 SQLite 原子提交。 | executor 20、TaskRuntime 默认并发 40、根启动前取消 1、SQLite 原子回滚 1。 |
| `81b1363e` | Java 队列锁／虚拟线程／可变上下文、整批错误级联策略 | 不适用。不复制 Java 实现，不增加高风险失败取消整批策略。 | 以 Rust 现有生产行为与上述回归为界。 |
| 区间 README 更新 | 源产品整体宣传与 Java 部署说明 | 不机械复制；本记录与对应 JSON 记录本地 Rust 适用能力。 | 逐源路径映射见 JSON。 |

Muse、SideChat、简洁工作台、仪式／装裱导出以及此前排除项均未纳入。

## Rust 观察器边界

- 全局恢复事件 ID 与 Run 局部 `seq` 分离。首次观察、Session／绑定变化、根恢复快照变化均从自身局部游标静默建立基线，旧请求被取消。
- 工具准备不等于执行；没有可验证 Run 身份的历史 ToolBlock 不产生新执行动画。终态不被迟到开始覆盖。
- `waitingInteraction`／`waitingDependencies` 抑制准备／执行脉冲。`completed` 必须伴随清理确认，且无 partial／needsAttention／取消未确认才播放完成；失败事实优先，`interrupted` 不当作用户取消。
- 409 过期游标令该 Run 静态降级，不重发 Query。已有有界分页、轮询退避、隐藏暂停和取消请求均保留。高频子任务状态不加速根轮询。

## 必要的迁移修正

1. 源默认按主题自动开启动效，改为显式开关与系统减少动态效果门控；Spider CSS 的循环边线也遵守该门控。
2. 广播 replace 会删除 Store action；真实 ConfigStore 反例先失败，改合并后通过。
3. 两新主题纳入 CodeBlock 的局部文字色域，银河代码底色改为不透明。标准文档模式下移除修正的反向验证仍失败，证明修正有必要。
4. 旧静态浏览器夹具缺 DOCTYPE，且忽略渐变背景。修正夹具并使用保守最差对比度计算；不降低 4.5／3 的原有阈值，不为夹具错误添加表头生产 CSS。
5. 仅新增 `three@0.180.0`、`@types/three@0.180.0` 与必要传递依赖；原 lock 中已有 package 记录未改变。

## 2026-10-12 验证记录

当日记录覆盖 **97 个文件**，其中生产文件 62 个、依赖文件 2 个、测试与验证文件 31 个、记录文件 2 个。92 项来源映射、原始文件清单和构建摘要见 [历史清单](2026-10-main-theme-sync.json)。原临时目录中的日志、截图和清单副本未随仓库提供。

| 门禁 | 结果 |
|---|---|
| Cargo 格式、zk-llm 全目标严格 Clippy | 通过 |
| 完整 zk-llm | 257 通过，4 个真实供应商用例忽略 |
| Rust 既有执行等价保障 | 62 通过，含 TaskRuntime 默认并发；未用串行结果代替 |
| 前端 lint、TypeScript、生产构建 | 通过 |
| 前端完整单测 | 173 文件、1542 项通过 |
| 主题浏览器回归 | 24 场景，16872 颜色／隔离断言通过，无业务请求 |
| 原有 Jelly 浏览器回归 | 42 场景通过，无业务请求 |
| 隔离真实 Rust 后端生产 E2E | 20 项通过，正常退出；前后服务二进制 SHA256 一致 |
| 契约／生成一致性 | 通过 |
| npm audit | 0 项漏洞 |

先前失败与修正记录保留：广播 action 反例、未经适配的源 observer（48 项中 36 失败）、CodeBlock 红测、静态主题夹具与透明底色、SSE fixture 的未登记模型，以及 E2E 动态 React CJS 导出读取错误。最后一项仅修测试夹具；测试异常后及首次完整运行的 trace 收尾曾停滞，需要停止所属测试进程；这些运行不计入最终通过。Monaco ESM 配色夹具现独立为 `theme-editor.spec.ts` 并关闭该文件的 trace，保留全部真实编辑器断言和截图；其余 E2E trace 保留。最终完整 20 项正常退出，未触及用户开发服务。

## 本机资源与构建身份

| 指标 | Spider | Galaxy |
|---|---|---|
| 三轮开启后的受测 GPU 对象数 | 49 / 49 / 49 | 64 / 64 / 64 |
| 最终待执行主题 RAF／存活受测 GPU 对象 | 0 / 0 | 0 / 0 |
| 帧间隔中位数／P95 | 16.7 / 16.8 ms | 16.7 / 49.94 ms |

这些短周期测量排除人为暂停区间；银河在同机门禁负载下存在较慢帧，不据此宣称稳定 60 FPS 或长期无泄漏。现有资源上限、暂停与降级保留，强动效默认关闭。

- 聚合源码 SHA256：`65d7b9b96f9d5f02d78c47f6e7828c58a31c30630b3370938963a2e2ac51c224`。
- 实测 Rust 二进制 SHA256：`a51b1f885143ba42fbf1ac0c85c577da499d80e02f360ae5659526a6a8ad1994`。
- 前端 77 个构建文件聚合 SHA256：`36339d9bb378ab7fc9ff1a4cd8f985627890d76748e4cb0d088c508432a07a7d`。

## 验证边界

- 所有 E2E 使用独立数据库、工作根、端口、UDS 配置和本地供应商 fixture；截图／日志属于测试数据。Python 在本轮 production fixture 中禁用，产生预期的 capability-probe 不可用警告。
- Monaco／ANSI 浏览器用例挂载真实组件与编辑器校验主题热切换，不启动用户终端、不打开项目文件。真实 Read／失败动效测试则通过完整 React → Rust → SQLite／本地模型链路。
- 页面隐藏以真实 Chromium 中受控的 Page Visibility 属性／事件驱动验证实际 RAF 和 GPU 暂停；Playwright 强制前台，未把操作系统最小化当作已通过的测试。输入法用例验证 composition 边界，不等同于所有 macOS 输入法的人工验收。
- 资源计数与帧间隔来自实际 WebGL／RAF 测量，是本机短周期回归，不能证明所有 GPU 上的长期性能。Three 懒加载及销毁、WebGL 不可用／上下文丢失均有真实浏览器验证。
- 真实供应商 4 项未运行；本轮没有完整重跑与变更无关的 Python、Office、五类 LSP、Keychain、全 workspace Rust 测试或安装器门禁，不把它们记为本次通过。
- 构建仍有既有大 chunk 提示；编辑器直接 ESM 浏览器夹具有上游缺失 sourcemap 提示，均无构建／行为失败。没有为消除提示扩大依赖升级。
