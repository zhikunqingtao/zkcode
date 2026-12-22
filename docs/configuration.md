# 配置参考

zkcode 0.1.x 仅支持 macOS Apple Silicon 本地运行。`./dev` 会把仓库根目录中被忽略
提交的 `.env` 按数据解析，并强制后端绑定 `127.0.0.1`；不会用 shell 执行配置内容。
修改配置后执行 `./dev restart` 生效。

## 配置文件规则

首次执行 `./dev bootstrap --start` 会从 [`.env.example`](../.env.example)
创建 `.env`，已有文件不会被覆盖。正式语法只允许空行、`#` 注释和 `KEY=VALUE`；值可
不加引号、使用单引号或双引号。不支持 `export`、变量插值、命令替换、多行 shell、重定向
或续行。配置始终作为字符串传给子进程，不会执行。不要提交、截图或粘贴真实密钥。

## 模型与首次启动凭据

仓库包含用于发行体验的公开引导数据库。`ZK_DEV_ALLOW_DEMO_CREDENTIAL`
只接受 `0` 或 `1`，源码开发默认为 `0`：不导入公开凭据，并在重启时从运行库中
持久移除能通过来源标记或当前/历史公开 seed 指纹精确证明的旧 demo key。相同 provider 下
值不同的用户密钥会保留。只有维护者显式设置 `ZK_DEV_ALLOW_DEMO_CREDENTIAL=1`
时，源码入口才允许验证发行体验。公开凭据对所有下载者可提取且可能随时失效，
不能当作秘密或用于敏感内容。

建议启动后在 **设置 → API Keys** 替换为自己的凭据；也可以在 `.env` 配置。
以普通 DashScope 和默认模型 `dashscope/qwen4-max` 为例：

```dotenv
LLM_PROVIDER_DASHSCOPE_API_KEY=在本机填写真实密钥
LLM_PROVIDER_DASHSCOPE_MODELS=dashscope/qwen4-max
ZK_DEFAULT_MODEL=dashscope/qwen4-max
```

模型清单必须包含默认模型。多个 provider 可以同时配置；只有 API key 非空的
provider 会被注册。通用变量规则如下：

| 变量 | 说明 |
|---|---|
| `LLM_PROVIDER_<NAME>_API_KEY` | provider 密钥；同一 provider 多把密钥可用逗号分隔 |
| `LLM_PROVIDER_<NAME>_MODELS` | 逗号分隔模型清单 |
| `LLM_PROVIDER_<NAME>_BASE_URL` | 可选的兼容端点覆盖 |
| `LLM_PROVIDER_<NAME>_DEFAULT_MODEL` | 可选的 provider 默认模型覆盖 |
| `ZK_DEFAULT_MODEL` | 新建 Session 的默认模型 |
| `LLM_HTTP_WRITETIMEOUTSECONDS` | 请求体上传停滞超时，默认 10 秒。按 HTTP 客户端读取请求体分块之间的间隔计时，不含等待模型生成的时间 |
| `ZK_MODEL_FALLBACK_CHAIN` | 冒号分隔的模型降级链 |
| `ZK_ROOT_TASK_TOKEN_BUDGET` | 可选的根任务 token 硬上限；默认留空、不限制 |
| `ZK_ROOT_TASK_COST_BUDGET_USD` | 可选的根任务费用硬上限；默认留空、不限制；配置时精确到 nano-dollar 入账 |
| `ZK_ROOT_TASK_DEADLINE_SECONDS` | 根任务时限上界，默认 21600 秒。普通会话和 Query 默认 5400 秒，可在会话执行设置或通过 `timeoutSeconds` 指定，含排队及等待审批时间 |

默认运行不会因为 token 或费用达到固定阈值而终止任务，但仍会持久记录每次模型调用的
真实 usage 和费用。Deadline、最大轮数、取消和 usage 完整性检查继续生效。只有显式配置
上述两个可选变量或在 API 请求中传入 `maxBudgetUsd` 时，才启用相应硬上限。

`<NAME>` 支持 `DASHSCOPE`、`DASHSCOPE_TOKEN_PLAN`、`DEEPSEEK`、`MOONSHOT`、
`KIMI_CODE`、`OPENROUTER`、`ZHIPU`、`MINIMAX`、`MINIMAX_TOKEN_PLAN`、`ZENMUX`、`ANTHROPIC` 和 `OPENAI`。服务内置这些
provider 的官方端点；只有使用兼容代理或私有网关时才需要覆盖 `BASE_URL`。
`OPENAI` 默认固定使用 `https://api.openai.com/v1`，不会把 OpenAI key 发送到
DashScope；只有用户显式设置 `LLM_PROVIDER_OPENAI_BASE_URL` 才会改写该端点。

如果没有配置任何 `LLM_PROVIDER_*_API_KEY`，服务会回退到旧的单 provider
变量 `ZK_LLM_API_KEY`、`ZK_LLM_BASE_URL` 和 `ZK_DEFAULT_MODEL`。

### 模型目录与渠道

新会话优先使用百炼的 `deepseek-v4.1-flash`。如果该渠道未启用，服务会从已注册
模型中选择可用的默认值。旧式单密钥 DashScope 入口默认使用 `dashscope/qwen4-max`。
模型选择器优先展示百炼订阅模型。密钥配置只对相应渠道生效。

新会话、Query 和子 Agent 支持 `light`、`standard`、`premium` 三个模型别名。
精确匹配已注册型号时直接使用该型号。其余情况先读取 `AGENT_MODEL_LIGHT`、
`AGENT_MODEL_STANDARD`、`AGENT_MODEL_PREMIUM`，未设置时使用用户配置
`modelAliases` 中对应的小写键。目标填写下表中的本地 ID。未设置或目标未注册时，
使用当前可用的默认模型。旧式单网关允许自定义具体型号，别名之间不能相互引用。
保存别名或调整渠道密钥后，新请求立即使用更新后的映射，已创建会话保留具体型号。

| 渠道 | 环境变量中的 `<NAME>` | 默认清单中的本地模型 ID |
|---|---|---|
| 百炼订阅 | `DASHSCOPE_TOKEN_PLAN` | `deepseek-v4.1-flash`、`bailian/glm-5.4`、`qwen4-max` |
| 通义按量 | `DASHSCOPE` | `dashscope/qwen4-max` |
| DeepSeek 直连 | `DEEPSEEK` | `deepseek-flash` |
| 智谱直连 | `ZHIPU` | `glm-5.4` |
| MiniMax 按量 | `MINIMAX` | `MiniMax-M4` |
| MiniMax M Plan 订阅 | `MINIMAX_TOKEN_PLAN` | `minimax-plan/MiniMax-M4` |
| OpenAI 直连 | `OPENAI` | `gpt-6.3-astra` |
| OpenRouter | `OPENROUTER` | `openrouter/anthropic/claude-fable-5.2` |
| ZenMux | `ZENMUX` | `anthropic/claude-fable-5.2`、`anthropic/claude-opus-5.5`、`anthropic/claude-sonnet-5.5`、`anthropic/claude-haiku-5.5`、`openai/gpt-6.3-astra`、`google/gemini-4-neon`、`x-ai/grok-4.7`、`meta/muse-wonder-1.0` |

同名上游模型按渠道分开注册。会话和降级链使用表中的本地 ID，发往对应上游时
才去掉渠道限定前缀。MiniMax 按量端点为 `https://api.minimax.chat/v1`，M Plan
订阅为 `https://api.minimax.cn/v1`。两个 M4 渠道均固定使用 `max` 推理强度。
按量 Qwen 4 Max 的美元预算参考沿用原目录的估值，实际费用以渠道账单为准。

直连 Astra 使用 Responses API 和 `max` 推理强度。系统提示放在首条 developer
消息中以复用缓存前缀。ZenMux Astra 使用 `xhigh`，关闭思考时使用 `low`。
ZenMux Claude 使用 Chat Completions，发送前会将可信图片转换为 Base64。
发生模型或密钥切换、历史变更、签名校验失败时，后续请求只保留公开会话内容。
若旧的 `*_MODELS` 清单仅包含已下线的 ID，该渠道不会注册。移除清单覆盖
即可恢复内置目录，也可显式指定当前模型 ID。

### Kimi 双渠道

| 渠道 | 密钥变量 | 默认模型 |
|---|---|---|
| Moonshot 按量 | `LLM_PROVIDER_MOONSHOT_API_KEY` | `kimi-k3.1-pro-highspeed` |
| Kimi Code 订阅 | `LLM_PROVIDER_KIMI_CODE_API_KEY` | `k3.1-pro-highspeed` |

两个渠道分别注册。Highspeed 的流式对话只接受 `max` 作为显式推理强度，
省略时也使用 `max`。
这些模型和下述 K3.1 Pro 始终开启思考。Query 同时指定 `thinking=disabled`
和有效的 `effort` 时，会按开启思考执行。无效强度会在切换会话模型前被拒绝。

模型适配层发送 Highspeed 同步摘要请求时也使用 `max`。
独立的上下文压缩通道（`LLM_COMPACT_MODEL`）目前未启用 Kimi 摘要。

按量渠道的内置成本估算为每千 token 输入 0.004 美元、输出 0.020 美元。
订阅渠道不按量估算，实际可用模型和费用以账户为准。

已有 `LLM_PROVIDER_<NAME>_MODELS` 会覆盖该渠道的内置清单。希望继续使用
Pro 时，将 `kimi-k3.1-pro` 或 `k3.1-pro` 显式列入对应渠道的清单，仍支持
`low`、`high`、`max`。旧 ID 不会自动改写为 Highspeed。切换时请同步核对
`LLM_PROVIDER_<NAME>_DEFAULT_MODEL`、`ZK_DEFAULT_MODEL` 和显式降级链中的模型 ID。

有模型清单时，`ZK_MODEL_FALLBACK_CHAIN` 会按原顺序跳过未登记的候选，
跳过项不占用三项上限（含主模型）。请求显式指定的备用模型必须已登记。
仅设置旧式 `ZK_LLM_BASE_URL` 和 `ZK_LLM_API_KEY` 的单网关仍可透传
自定义主模型和全局降级链。旧版会话切换到可用默认模型的逻辑保持原样。

Chat Completions 若在有效 `finish_reason` 前收到 `[DONE]` 或 EOF，
或 Responses 在终止事件前断流，当前生成会报告错误，不会自动重发或切换供应商。
Anthropic 需要所有内容块关闭、有效的停止原因和 `message_stop`。未完成的工具声明和损坏的参数不会交给工具执行。

连接建立失败时，只有能确认尚未发送请求体、也没收到响应，才按零消耗结算并允许依照已有策略重试或切换模型。若请求可能已送达，缺失的用量仍为未知。启用预算检查时，这会阻止下一次付费调用，包括收到 429 后的自动重试。

### 用量与费用

打开聊天页的会话详情查看本轮和会话累计用量。统计以实际发出的模型请求为单位，子任务、重试和压缩请求各自入账。上下文占用是单次请求的窗口指标，和累计输入量分别展示。未返回的用量、缺少定价的费用保留未知，不能按零元理解。

- 总量按输入和输出相加。输入已包含缓存读取与写入，合并会话和恢复合并时也只计一次。详情可查看小于一分钱的人民币估值。若读取统计失败，重试只会重新查询用量。
- 美元成本沿用渠道预算配置。人民币参考价来自[仓库价格表](../crates/zk-engine/src/llm_ledger/model-prices.md)，按照请求时的型号、输入档位和缓存类别估算。两者独立计算。更新表后需重建服务，旧记录不按新价格回填。实际扣费请核对供应商账单。
- `GET /api/runs/session/{sessionId}/usage` 返回会话统计。`GET /api/usage/summary` 以 `groupBy=model` 或 `groupBy=agent_type` 归组，默认查近 30 个 UTC 日。`from` 和 `to` 接受 `YYYY-MM-DD`，含首尾两天。两个接口都需要当前会话的 `X-Session-Id`，路径或参数中指定的会话必须与它一致。

### WebSearch

在启动服务前选定搜索后端，变更环境配置后重启。搜索与聊天模型分别选择。

| `WEB_SEARCH_BACKEND` | 行为 |
| --- | --- |
| `auto` 或未设置 | 优先使用已配置的 `ZK_WEB_SEARCH_ENDPOINT`（SearXNG），缺省时使用 MCP 搜索。 |
| `mcp` | 只使用当前已连接且开放相应工具的 MCP 服务。 |
| `deepseek` | 显式启用可能计费的 DeepSeek Search，默认请求 `https://api.deepseek.com/v1/tools/search`。 |

DeepSeek 优先读取专用 `WEB_SEARCH_DEEPSEEK_API_KEY`。仅在官方地址且未设专用密钥时，依次查找已保存的 DeepSeek 凭据和 `LLM_PROVIDER_DEEPSEEK_API_KEY`。自定义 `WEB_SEARCH_DEEPSEEK_BASE_URL` 只接受 HTTPS 基址，必须另配专用密钥。配置错误或请求失败时不会改投其他提供方。

工具参数 `limit` 取 1 至 10。`allowed_domains` 和 `blocked_domains` 二选一，最多五个域名。服务端在结果返回后再过滤链接。只有支持正文的后端才会提供 `include_content`，按需请求会增加传入模型的内容。

### 语音输入与朗读

语音输入与朗读只使用普通 DashScope 凭据（设置项 `dashscope` 或
`LLM_PROVIDER_DASHSCOPE_API_KEY`），不使用 Token Plan 或旧单 provider 凭据。
TTS 固定使用 `qwen3-tts-flash` 的 `Cherry` 音色；麦克风录音需要 HTTPS 或 localhost
安全上下文。

## 服务与工作区

| 变量 | 支持配置中的默认值 | 说明 |
|---|---|---|
| `ZK_HOST` | `127.0.0.1` | 只允许 loopback；`./dev` 启动器会强制覆盖 |
| `ZK_PORT` | `8082` | 本地后端端口 |
| `ZK_AUTH_MODE` | `localhost` | 当前唯一支持的鉴权模式；启动时强制覆盖 |
| `ZK_DB_PATH` | `.zk/data.db` | 单库 SQLite 路径，相对仓库根目录 |
| `ZK_DEMO_CREDENTIAL_DB` | `configuration/bootstrap/demo-credentials.db` | 公开、只读的首次启动种子库；不应指向用户运行库 |
| `ZK_DEV_ALLOW_DEMO_CREDENTIAL` | `0` | 源码开发公开 demo 门控；仅接受 `0/1`，修改后需重启 |
| `ZK_SNAPSHOT_DIR` | `~/.zk/snapshots` | Session 快照目录 |
| `ZK_WORKSPACE_DEFAULT_ROOT` | 当前启动目录 | 目录选择器的初始根 |
| `ZK_WORKSPACE_ALLOWED_ROOTS` | 空 | 可选的逗号分隔绝对路径白名单；空表示本机路径不设限 |
| `ZK_LOCAL_PICKER_ENABLED` | `true` | 启用 macOS 本机目录和文件选择器 |
| `ZK_STATIC_DIR` | 自动探测 | 后端静态资源目录 |
| `ZK_CORS_ALLOWED_ORIGINS` | 空 | 额外 loopback 开发源；不用于远程部署 |
| `ZK_LOG` / `RUST_LOG` | `info` | 服务日志级别 |

`ZK_WORKSPACE_ALLOWED_ROOTS` 为空时，Rust 和 Python 都不施加全局路径白名单，适合
本机单用户安装；`WORKSPACE_ROOT` 只作为相对路径的解析起点。Project 选择仍要求
本机直连和本地选择器授权，路径规范化、敏感路径检查与每次操作的 Admission 也仍会
执行。需要额外隔离时，再显式配置一个或多个允许根目录。

## Python 与浏览器

| 变量 | 默认值 | 说明 |
|---|---|---|
| `ZK_PYTHON_ENABLED` | `true` | 启动 Python sidecar 并注册动态能力 |
| `ZK_PYTHON_UDS` | `./dev` 使用 `.runtime/python.sock` | 权限为 `0600`；`.env.example` 与开发脚本显式覆盖。直接启动 Rust 且未设置该变量时使用 `~/.zkcode/python.sock` |
| `ZK_PYTHON_SERVICE_DIR` | `python-service` | sidecar 源目录；`./dev` 会设为绝对路径 |
| `ZK_PYTHON_CMD` | 自动探测 | `./dev` 会固定使用项目 `.venv` |
| `ZK_PYTHON_HEALTH_CHECK_INTERVAL_MS` | `30000` | 健康检查间隔 |
| `BROWSER_TYPE` | `chromium` | Playwright 浏览器类型 |
| `BROWSER_CHANNEL` | 空 | 空值使用锁定的 Playwright Chromium；`chrome` 使用系统 Chrome |

`./dev sync` 会执行锁定依赖安装和
`python -m playwright install --only-shell chromium`，并把 Headless Shell 与 FFmpeg
放在 `.runtime/playwright`。浏览器下载或真实启动冒烟失败都会让同步失败，不会伪装成
浏览器能力可用。

## 生产能力门

| 变量 | 默认值 | 说明 |
|---|---|---|
| `ZK_AGENT_ENABLED` | `true` | 启用 Agent 生产装配；子任务默认 30 分钟，超时收尾最多 30 秒 |
| `ZK_COORDINATOR_MODE` | `0` | 进程级顶层 Coordinator 模式；仅接受 `0` / `1`，修改后必须重启 |
| `ZK_AGENT_WRITE_ENABLED` | `true` | 允许已授权的子 Agent 写工具；共享工作区仍受独立开关与 lease 门控 |
| `ZK_SHARED_WORKSPACE_ENABLED` | `false` | 共享工作区还需 Agent、子代理写工具和工作区租约。使用 `writePaths` 列出 1–32 个具体相对文件，仅允许父任务范围内的 Edit、Write。省略文件列表时保持只读。 |
| `ZK_AUTO_RESUME_SAFE_TASKS` | `false` | [只读报告续跑](task-runtime-v4.md#read-only-report-recovery)。原进程和首次重启都需开启。原任务要明确限制工具范围，设定 token 与费用上限并保有有效期限。支持独立 Read，或已全部完成的只读后台 Agent 批次。最多发起一次无工具的模型请求，可能计费。 |
| `ZK_CRON_ENABLED` | `false` | 启用 SQLite 持久调度；还需统一 Agent TaskRuntime 真实装配 |
| `ZK_SWARM_ENABLED` | `false` | 显式启用进程内团队；还需 Agent、`ENABLE_AGENT_SWARMS` 功能开关及已初始化的统一 TaskRuntime |
| `ZK_WORKTREE_ENABLED` | `true` | 隔离工作树；完成后保留交付，提交、合入与移除均需显式操作 |
| `MCP_REGISTRY_PATH` | `configuration/mcp/mcp_capability_registry.json` | MCP 身份与能力授权注册表 |
| `ZK_MCP_PROFILES_FILE` | 留空 | 可选的外部服务凭据文件，使用工作区外的绝对路径 |

关闭生产能力门会返回稳定的不可用结果，而不是装配宽松或空实现。健康接口分别
报告每项能力的 `configured` 与 `executable`；sharedWorkspace 只有四项条件全部
满足才可执行。Swarm 的 `configured` 忠实反映环境开关；同时满足 Agent、
`ENABLE_AGENT_SWARMS`、已初始化的启动 epoch 与统一 Agent runtime 后，
`executable` 才为 `true`。显式开启 Swarm 而前置条件不足时，API 返回
`FEATURE_NOT_READY`，readiness 返回 `NOT_READY`。自动恢复的 `executable` 表示
开关已开启、启动代次有效且对话引擎已装配。每个任务仍需单独核验。恢复父任务
时还需启用 Agent。子任务不会重跑，缺少必要证据的父任务保留在 `needsAttention`。

团队仅支持 `IN_PROCESS` worker。创建请求未显式覆盖时，优先采用已有的
`user_config.swarm` 设置；完全未配置时 `maxWorkers=5`、`taskQueueSize=50`、
`workerIsolation=readOnly`。队列认领、输出、广播、停止与预算统一归属 TaskRuntime。
写 worker 需显式选择 `workerIsolation=worktree`，并同时通过 Agent 写工具与 Worktree
开关及每次实际工具授权；完成后保留隔离交付，Git 提交和合入仍由显式操作触发。
迁移不改变 Swarm 默认关闭状态或已有用户设置。

### 团队异常提醒与中止

团队快照中的 `runId` 标识本次执行，`anomalyRules` 仅传递命中的规则。数据库在当前运行中最多取最近 10 次已开始并结束的实际工具调用。前端按会话、团队、worker、运行和规则区分提醒，提醒本身不会停止任务。

| 规则 | 触发条件 |
| --- | --- |
| `loop_detection` | 至少 8 次调用，其中连续至少 5 次工具名和保存的输入完全相同。超过 64 KiB 的输入不参与相等比较。 |
| `error_cascade` | 至少 5 次调用，其中至少 4 次失败。 |
| `stall_detection` | 已有工具结束样本，最近结束和任务、运行、模型进展均超过 90 秒，状态仍在运行，没有执行中的工具或模型请求。 |

中止单个 worker 时提交所属 `sessionId`，界面同时携带当时的 `runId`。服务端拒绝归属不符或已换轮的请求。调用方需要分别读取 `cancelRequested`、`status`、`cleanupStatus` 和 `auditRecorded`。超时先查看当前运行。取消和审计分两次持久化，若取消已落库而审计缺失，可在同一运行上重新核对并补记，审计按 Run 去重。不要将旧提醒用于新的运行。

## 外部 MCP 服务

服务开关与工具开关分开保存。内置的 17 个服务在没有显式偏好时只开放 `zhipu-websearch`、`amap-maps`、`QwenImage`、`WanVideo`。目录里列出的 83 项能力中，这四项服务合计覆盖 25 项。实际可调用范围还受凭据、连接结果、单项能力和会话权限限制。禁用服务会撤销工具目录并停止新调用，子任务沿用父级限制。

另有三个可选接入。先在仓库和项目工作区以外创建私有 JSON 文件，文件归当前用户所有，权限设为 `0600`，最大 64 KiB，使用普通文件，避免软链接或硬链接。在本地启动配置中设置 `ZK_MCP_PROFILES_FILE` 指向它的绝对路径。不要把凭据放进项目文件、命令行或聊天记录。示例中只保留需要的对象，将示意值替换为实际值。解析器拒绝未知字段，文件或程序无效会在启动时报告错误，暂时移除这个可选配置即可按原方式启动。

```json
{
  "github": {
    "executable": "/absolute/path/to/github-mcp-server",
    "token": "<github-read-only-token>"
  },
  "context7": {
    "apiKey": "<context7-key>"
  },
  "alibaba-cloud-ops": {
    "executable": "/absolute/path/to/alibaba-cloud-ops-mcp-server",
    "accessKeyId": "<read-only-access-key-id>",
    "accessKeySecret": "<access-key-secret>"
  }
}
```

| 服务 | 连接与可用工具范围 |
| --- | --- |
| GitHub | 指定已安装的本地可执行文件。使用 `stdio`、只读与 Lockdown 模式，只发布 `get_me`、`get_file_contents`、`search_code`、`list_branches`、`list_commits`、`list_pull_requests`、`pull_request_read`。 |
| Context7 | 固定使用 `https://mcp.context7.com/mcp`，密钥通过 HTTP Authorization 传递，仅发布 `resolve-library-id`、`query-docs`。 |
| 阿里云运维 | 指定已安装的本地可执行文件，可附加 `securityToken`。通过 `--visible-tools` 传入 `ECS_DescribeInstances`、`ECS_DescribeRegions`、`ECS_DescribeSecurityGroups`、`OSS_ListBuckets`、`OSS_ListObjects`。 |

本地程序须来自可信来源，归当前用户或 root 所有，组和其他用户不可写。服务进程由当前用户运行，工具白名单限制 zkcode 暴露的工具，无法隔离程序本身的文件访问。请只授予只读、最小范围的服务商凭据。启动器不会安装依赖、拉取镜像或搜索项目中的可执行程序。配置时可参考源仓采用的 GitHub MCP v1.11.0、阿里云运维 MCP 0.9.27，实际兼容性需在自己的账号下验证。

重启后到 MCP 管理页查看并手动开启所需服务，核对连接状态与实际工具名。首次配置默认关闭，已有显式选择优先。应用会保留开关，修改文件需重启。专用配置整体覆盖同名工作区配置，避免将一个服务的凭据拼接到另一个端点。三个固定名称的工具过滤也适用于同名自定义服务。通用 STDIO 子进程只继承必要的执行路径、主目录、语言、临时目录、时区、证书等基础环境，其他必要环境应通过该服务自己的 `env` 显式传入。浏览器中的管理目录仅展示可用工具名及本地注册的简介。

## 功能开关

开关只认 `ZK_FEATURE_<NAME>`。zhikuncode 使用的 `FEATURE_<NAME>` 和裸名（如
`SELF_CORRECTION_LOOP`）不再读取，避免两个项目在同一 shell 中互相串扰。
发布配置显式开启 `THINKING_MODE`、`COORDINATOR_MODE`、`WEB_BROWSER_TOOL`、
`GIT_ENHANCED_TOOL` 和 `RUNTIME_VERIFICATION`。`AGENT_TRIGGERS`、
`RESOURCE_MONITOR` 与 `SELF_CORRECTION_LOOP` 默认关闭。

`ZK_COORDINATOR_MODE` 是启动期读取并冻结的进程级开关，默认 `0`，只接受精确的
`0` 或 `1`；空串、`true`、带空格的值等均会使启动失败。有效模式还要求
`COORDINATOR_MODE` feature flag 与 `ZK_AGENT_ENABLED` 同时开启；若有效模式下关闭
Agent runtime，服务会 fail-fast。修改任一相关配置后必须重启，不会按消息关键词自动
开启，也不会因恢复旧 Session 改写进程模式。它不能绕过显式 Swarm API 的硬性门禁。
除非正在开发相应功能，不建议修改未列在 [`.env.example`](../.env.example) 中的内部开关。

## 管理员端点

`ZK_ADMIN_PASSWORD` 为空时管理员端点关闭。若本地调试需要开启，应只在 `.env`
中设置强密码，且仍不得把服务暴露到 loopback 之外。

`GET /api/admin/usage/summary` 按 UTC 日期跨持久会话汇总。参数为 `from`、`to` 和 `groupBy`，与[会话统计](#用量与费用)一致。使用现有管理员登录 Cookie 或管理员 Bearer 凭据，请勿把密码写入网址或共享脚本。未设置管理员密码或验证失败会返回 403。此入口拒绝会话选择参数和 `X-Session-Id`，普通会话和手机网关均不能直接授权访问。

结果只按实际模型或代理类型返回汇总数。一次运行发生模型切换时可以计入多个型号的运行数，每次模型请求只计费一次。`unpricedRuns` 大于零时，`totalCostCny` 只包含已知估价。临时会话不参与此跨会话查询。

安全边界与数据去向分别见 [安全策略](../SECURITY.md) 和
[数据与隐私](data-and-privacy.md)。


## 2026 年 10 月新增配置

新配置仅在未设置时采用默认值，已有有效模型、辅助路由与界面偏好保留。
前端的“当前会话模型”只更改当前会话，“新会话默认模型”只影响之后创建的会话。

| 配置 | 默认值与用途 |
|---|---|
| `LLM_PROVIDER_KIMI_CODE_API_KEY` | 为空时不注册订阅渠道，模型清单见 [Kimi 双渠道](#kimi-双渠道) |
| `LLM_PROVIDER_OPENROUTER_API_KEY` | 空，不注册 OpenRouter；同名跨渠道型号用 `openrouter/` 前缀隔离 |
| `LLM_PROVIDER_<NAME>_KEY_SELECTION_STRATEGY` | ZenMux 为 `PRIORITY_FAILOVER`，其余为 `ROUND_ROBIN` |
| `LLM_PROVIDER_ZENMUX_ALLOW_PAID_FAILOVER` | `false`；同时配置订阅与按量 Key 时，只有显式 true 才允许切换到按量 Key |
| `LLM_COMPACT_PROVIDER` / `LLM_COMPACT_MODEL` | `deepseek` / `deepseek-flash`，独立压缩摘要通道 |
| `LLM_COMPACT_THINKING_MODE` | `max` |
| `LLM_COMPACT_MAX_COMPLETION_TOKENS` / `LLM_COMPACT_MAX_SUMMARY_TOKENS` | `8192` / `4096` |
| `LLM_COMPACT_TIMEOUT_MS` | `90000` |
| `ZK_VISION_FALLBACK_MODEL` | 未配置时沿用视觉路由选择；显式目标必须具备图片能力 |
| `ZK_FAST_MODEL` / `LLM_FAST_MODEL` | 可选快模型路由，前者优先；显式 `ZK_LIGHTWEIGHT_MODEL` 继续优先于快模型。快模型缺省或无效时保留已有轻量/默认路由 |
| `ZK_INTERACTION_FIRST_CLIENT_WAIT_SECONDS` | `600`，仍受所属任务总期限约束 |
| `ASR_CORRECTIONS` | `规范词:变体1,变体2;另一规范词:变体`；未设置时包含产品名热词 |

摘要通道不可用时使用本地压缩回退。摘要、重试、降级和会话合并的物理调用均记入费用账本，
受真实金额及 token 预算约束；未知费用不会显示为已确认的零费用。

Skill 内容按当前会话保存的工作区隔离；未创建会话时，管理页面可选择已保存项目。
Managed、User、Bundled、MCP 来源全局共享，Project 与 Plugin 只对所属工作区可见。
无会话、无项目上下文的目录只展示全局来源，不使用服务进程启动目录的项目技能。
REST 在所有 Skill 目录、详情和开关请求中使用 `X-Session-Id` 或 `projectId` 查询参数，
二者不能同时提交；客户端不能以任意路径指定技能根目录。

项目与用户 Skill 同时读取以下兼容路径；不移动、删除或自动启用已有文件。

| 来源 | 同来源目录优先级（从低到高） |
|---|---|
| 项目 | `<workspace>/.zhikun/skills` → `<workspace>/.zk/skills` → `<workspace>/.zkcode/skills` |
| 用户 | `~/.zhikun/skills` → `~/.zk/skills` → `~/.zkcode/skills` |

同名技能仍按 managed > user > project > plugin > bundled > MCP 选择来源；例如用户旧目录
中的技能也优先于项目当前目录的同名技能。热重载保持确定顺序，删除胜者后回退到仍存在的
下一候选；读取失败时保留最近有效内容并重试。管理页面开关是全局开关，按技能规范名称
事务存储，同名覆盖、删除回退和热重载都不会绕过禁用状态。

通过聊天手动调用 Skill 时，`allowed-tools` 会进一步限制当前可用工具，不能扩大父级许可。无法识别的工具或模型会使调用失败。`context: fork` 需要 Agent 执行通道，直接调用不会在原会话里展开。项目中的 `translate` 用于编程语言间的迁移，`browser-e2e-test`、`full-page-screenshot` 和 `subagent-driven-development` 分别用于页面回归、长页截图和分工开发。

本地插件元数据存放在 `~/.zk/plugins/<目录名>/manifest.toml`。服务启动时只读取声明，单份上限为 64 KiB。声明 Hook 名称不会自动执行代码。独立的 Hook、Skill 和 MCP 配置各自执行权限检查。

记忆文档整体保存携带 scope revision，冲突返回 409；Markdown 只是数据库条目的可逆视图。


### 个人偏好和项目记忆

`ZK_MEMORY_INCLUDE_GLOBAL` 默认关闭。设为 `1` 或小写 `true` 并重启后，绑定项目的持久根聊天在允许 Memory 工具且使用默认系统提示时，可同时使用显式全局 USER 偏好。项目记忆优先，两者共用提示预算。全局条目仅在本地排序，选中内容会随系统提示发送给当前主模型。临时会话、MCP、子任务及自定义系统提示不引入这层全局偏好。

保存上下文检查点时，系统提示中的个人偏好段会替换为 `[personal memory omitted]`，并标记该检查点无法逐字还原。该处理只作用于这段提示，模型已生成的正文仍按会话的保留策略处理。

### 会话工具范围

在「当前会话执行设置」展开「会话工具开关」，按名称或说明查找工具。切换后等待读回结果。开关作用于本会话此后创建的根任务，子任务继承上限，运行中任务继续使用启动时的范围。后端重启后，会话开关恢复默认。已有任务的工具上限仍按任务记录核验。

用 `/allowed-tools` 查看当前会话目录中开启的工具，用 `/permissions` 查看权限。开启工具后，实际调用仍需满足任务范围和执行权限。例如禁用 Bash 后再创建的任务，不能借活动面板的检查按钮执行 Bash。

活动面板的批准和拒绝仅记录对已有调用的审查意见。展开支持检查的活动后，可点「运行类型与静态检查」。这会在相应工作区当前文件上运行项目工具，可能执行项目代码。先核对工作区和权限，检查结果按单项及整组证据查看。具体范围见[执行链路复查与实测](migration/2026-12-execution-review.md)。

### 可选可视化意图建议

`ZK_VISUALIZATION_AUTO_ROUTING_ENABLED` 默认关闭，仅 `true` 或 `1` 开启。开启时还需显式配置 `ZK_VISUALIZATION_MODEL`；未单独指定时只使用已有 `ZK_FAST_MODEL` / `LLM_FAST_MODEL`，不自动选择主模型或新按量 Key。分类请求进入当前 Task 的真实费用、token 和期限账本，最多 256 输出 token、15 秒。无允许的原生 Visualization 工具时不发分类请求。Run 内上下文去重有界为 32 条，正向建议只生成一次；用户的显式 Visualization 调用不受此自动建议次数限制。

自动结果是标为“尚未执行分析”的建议卡片。点击分析入口后仍使用原项目/会话授权，不把意图分类当作已查询数据或新的工具许可。既有免费 `/visualize` 命令和图表参数保持兼容。
