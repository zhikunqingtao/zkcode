# zkcode

面向 macOS 本地开发的 Rust-native AI 编码助手，从 [ZhikunCode](https://github.com/zhikunqingtao/zhikuncode)（Java 后端）演进而来。

当前版本 **0.1.0 Beta**，仅验收于 Apple Silicon macOS 环境。

[快速开始](#快速开始源码开发-beta) · [配置说明](#配置说明) · [开发者指南](#开发者指南) · [故障排查](docs/troubleshooting.md) · [安全说明](#安全说明) · [更新日志](CHANGELOG.md)

## 核心能力

- REST、原生 WebSocket、SSE 和 CLI 连续对话
- 内置工具：Read、Edit、Write、Bash、Notebook、搜索、可视化、验证
- 统一授权准入：路径、命令、敏感数据、PRE Hook
- 持久化：Session、Run、Task、Snapshot、Evidence、Artifact、Workbench（单库 SQLite）
- 多 Agent 协作：可靠的 attached 子 Agent；Team/Swarm 在统一运行时门禁通过前失败关闭
- MCP Client/Server、Python UDS sidecar、Playwright 浏览器回放
- 多 LLM Provider：DashScope、DeepSeek、Moonshot、Kimi Code、OpenRouter、ZenMux、Zhipu、MiniMax、Anthropic、OpenAI 等
- 多供应商模式默认使用百炼订阅的 `deepseek-v4.1-flash`。只有普通 DashScope 密钥时默认使用 `dashscope/qwen4-max`。
- Qwen 4 Max、GLM-5.4、MiniMax M4 的按量和订阅渠道分别配置。选择模型时请核对渠道和[对应的模型 ID](docs/configuration.md#模型目录与渠道)。
- OpenAI 直连与 ZenMux 的 GPT-6.3 Astra 使用 Responses API。ZenMux 的 Claude 图文对话支持流式输出和工具调用后的签名续传。
- GFM/工作区图片渲染，以及基于 DashScope 的语音输入和助手消息朗读

## 2026 年 12 月能力同步

- 模型选择器使用当前可用目录，支持模型档位和渠道切换。会话详情可查看每轮用量、缓存、速度和费用估算。参阅[模型配置](docs/configuration.md#模型目录与渠道)和[统计口径](docs/configuration.md#用量与费用)。
- 在聊天输入框键入 `/`，选择 `/advisor`、`/symbols`、`/blame`、`/explain`、`/bug-hunter`、`/security-scan` 或 `/pr-review`。选择命令会填入草稿，补充目标后发送。分析仍经过当前会话的工具权限和预算检查。
- [WebSearch](docs/configuration.md#websearch) 可显式选择 DeepSeek 搜索。需要在手机上使用 Mac 工作区时，参阅[个人设备访问](docs/mobile-access.md)。
- 在会话列表里选择“按任务状态查找”，可以按标题、工作目录或要求搜索。在会话详情的“最近一次任务”核对交付文件、验证结果和遗留问题。
- 使用 LSP 的 `changeImpact` 查看修改范围的直接调用者。在[外部 MCP 服务](docs/configuration.md#外部-mcp-服务)中按需配置 GitHub、Context7 或阿里云只读工具。
- 在[当前会话执行设置](docs/configuration.md#会话工具范围)中限制下一轮工具。活动面板可恢复工具记录、保存审查意见并显式运行检查。参阅[执行链路复查与实测](docs/migration/2026-12-execution-review.md)。
- [全树复查与行为验证](docs/migration/2026-12-behavior-review.md)提供来源清单、测试边界和 SWE-bench 复现方式。
- [迁移清单与验收范围](docs/migration/2026-12-native-parity.md)列出上游版本、Rust 实现位置和保留差异。
- [运行时迁移与本地验收](docs/migration/2026-12-runtime-completion.md)说明长任务设置、后台 Agent、协作写入、临时网站检查和中断恢复，并列出验证结果与复核命令。

## 2026 年 10 月能力同步

本轮以 ZhikunCode `053adf90` 为固定来源。迁移范围、逐提交对应及验证状态见
[`docs/migration`](docs/migration/2026-10-upstream.json)，未通过或未运行的门禁独立记录。

- 对话采用轮次视图，默认 balanced：展开问题与最终答复，折叠执行过程。增加液态玻璃、
  飞船、花果山／凌霄与 Jelly 主题；强动效默认关闭，保留 system 主题，统一使用开发工作台。
- Worktree 和写 Agent 提供隔离开发、可追溯产物与保留路径。任务完成不自动提交或合入，
  显式操作会检查活动任务、目标变化、冲突及未交付更改。
- 支持会话搜索、运行状态、权限持久化和 2–5 个会话的可恢复合并。合并结果继承主会话权限；
  封存来源和产物通过 HandoffRead 查阅，原始记录只作为参考，不授予新的执行权限。
- 新增 Shell 任务和显式 attached／detached 生命周期。独立任务仍有会话归属、预算、输出与停止入口。
- Skill 页面使用全局开关，影响所有项目；记忆支持条目编辑和 Markdown 整体编辑，
  以 SQLite 条目为唯一来源，并发修改冲突时要求重新加载。
- 当前会话模型与新会话默认模型分开设置。ASR 最近对话上下文为可选开关，默认关闭；
  热词可通过 `ASR_CORRECTIONS` 配置。停止按钮需确认，Ctrl+C 立即停止。
- 本机 Office、PDF、媒体、OCR 工具链随 `./dev sync` 安装及验证，
  原生文档回归入口为 `./dev test office`。

## 模型、Markdown 与语音

- 聊天正文和 Memory 预览支持 GFM 表格、任务列表、删除线等语法。
- Markdown 图片可以使用 HTTP(S)、安全的 raster `data:image`、Blob URL，以及工作区内的
  绝对或相对路径。本地路径通过 Session 文件预览接口读取，不会直接暴露给浏览器。
- 输入区可通过“引用本地文件路径”选择任意本机文件。选择器不上传文件内容，
  仅将规范化后的绝对路径随消息发送给模型服务商；Word、PDF 等二进制文件不会因此自动解析。
- 语音输入使用 `qwen3-asr-flash`，录音最长 120 秒；助手消息完成后可使用
  `qwen3-tts-flash`、`Cherry` 音色朗读可见正文。
- ASR/TTS 只使用普通 DashScope 密钥（设置项 `dashscope` 或
  `LLM_PROVIDER_DASHSCOPE_API_KEY`），不使用 Token Plan 或旧 `ZK_LLM_API_KEY`。在
  **设置 → API Keys** 保存或删除密钥后，语音按钮会立即刷新。
- 麦克风要求 localhost 或 HTTPS 安全上下文。远程 Markdown 图片和经校验的 DashScope
  HTTPS 音频由浏览器直连第三方，相关隐私边界见 [数据与隐私](docs/data-and-privacy.md)。

## 技术栈

| 层 | 技术 | 版本 |
|---|---|---|
| 后端 | Rust（Axum + Tokio + rusqlite） | Rust 1.97.1，Edition 2024 |
| 前端 | React + TypeScript + Vite | Node 22、npm 10、React 18 |
| Python 服务 | FastAPI + tree-sitter + Playwright | Python 3.11 |

Rust workspace 成员：`zk-core`、`zk-db`、`zk-llm`、`zk-protocol`、`zk-engine`、`zk-tools`、`zk-mcp`、`zk-authz`、`zk-server`。

## 快速开始（源码开发 Beta）

> 这是面向 Apple Silicon macOS 15+ 的源码开发 Beta 入口。它会在 CI 中走同一套依赖同步、
> 构建和 Headless Browser 诊断；“完全没有 CLT/Homebrew/语言工具链”的干净机器安装仍属于
> 正式公开保证前的独立验收矩阵。

> **升级说明：** 当前版本只接受 greenfield 最终数据库 schema，不兼容旧版
> `.zk/data.db`，也不会原地迁移或回填。升级前请停止服务并备份旧数据库；随后移动或删除
> `ZK_DB_PATH` 指向的数据库文件，让服务创建新库。不要直接删除整个 `.zk/` 目录。

**系统要求**：Apple Silicon Mac、macOS 15+、可访问 Homebrew/npm/PyPI/Rust/Playwright
官方源或受信代理的网络。若未安装 Homebrew，当前 macOS 账户还必须具有管理员权限。
具体工具版本以 [`configuration/dev-toolchain.toml`](configuration/dev-toolchain.toml) 为准。

### 1. 获取代码

已有 Git 时推荐克隆，这也是后续提交代码必需的方式：

```bash
git clone https://github.com/zhikunqingtao/zkcode.git
cd zkcode
```

完全干净的 Mac 若尚无 Git/Command Line Tools，可先在 GitHub 选择 **Code → Download ZIP**，
解压并进入 `zkcode-main` 目录。如果解压工具丢失了可执行位，执行：

```bash
chmod +x dev install-zkcode.command start.sh stop.sh scripts/*.sh scripts/dev/*.sh scripts/parity/*.sh
```

### 2. 首次构建并启动

```bash
./dev bootstrap --start
```

`./dev` 会复用兼容工具链，以 side-by-side 方式补齐缺失版本，严格消费 lock，安装项目本地
Headless Shell，构建当前源码并验证 Rust Core、Python UDS sidecar 与 Vite。它不会 pull、
reset、checkout、修改 shell rc 或覆盖已有 `.env`。

缺少 Command Line Tools 时，macOS 会弹出 Apple 安装界面。缺少 Homebrew 时，普通
`bootstrap` 会在当前 Terminal 请求一次管理员授权；密码不回显是 `sudo` 的正常行为，
zkcode 不会读取或保存密码。**不要执行 `sudo ./dev ...`。**

`--yes` 只跳过项目的依赖安装确认，不绕过 Apple 安装界面或管理员权限，也不会在
终端询问 sudo 密码。无人值守环境只能在 Homebrew 已存在，或管理员已安全配置
sudo 缓存、免密授权或 `SUDO_ASKPASS` 时使用。

### 3. 验证首次启动

```bash
./dev status
./dev doctor --deep
```

默认配置下，`status` 应显示 backend、frontend 和 python 均为 `healthy`，然后打开
<http://127.0.0.1:5273/>。如果失败，不要删除 lock 或 PID 文件；按
[故障排查](docs/troubleshooting.md) 检查首个错误和 `.runtime/backend.log`、
`.runtime/frontend.log`。

没有配置 API Key 时服务和页面仍会启动，但模型对话不可用。启动后请在
**设置 → API Keys** 保存自己的 provider 密钥，或按 [配置参考](docs/configuration.md) 编辑 `.env`。
完全没有 Command Line Tools、Homebrew 或语言运行时的干净机器仍属于独立的发行验收场景。

### ⚠️ 关于演示凭据的重要说明

仓库中的演示凭据是供发行体验使用的公开测试凭据，不应被视为秘密，也不适合处理敏感
内容。源码开发入口默认不导入该凭据；对升级用户，下次重启还会从运行库中移除能与
公开 seed 来源或指纹精确匹配的旧演示密钥，不会按 provider 名删除用户自己的密钥。
请通过 **设置 → API Keys** 配置自己的密钥，保存后立即生效。也可以编辑 `.env`，
然后执行 `./dev restart`。若维护者需要验证发行体验，可在本机 `.env` 显式设置
`ZK_DEV_ALLOW_DEMO_CREDENTIAL=1`。

公开演示凭据存在以下限制：

- 每日有模型调用次数限额
- 密钥可能随时被平台封禁/吊销

申请并配置独立密钥：

1. 前往 [阿里云百炼平台](https://bailian.console.aliyun.com/) 申请百炼订阅密钥；
2. 在浏览器中打开 **设置 → API Keys**，在对应 Provider 输入自己的密钥并保存；保存后立即生效，无需重启服务。

若维护者显式启用了演示凭据，调用时出现 401/403 通常表示共享额度已用完或凭据已停用，
请按上述步骤改用自己的密钥。

## 安装完成后的日常使用

| 命令 | 用途 |
|---|---|
| `./dev up` | 同步变更、增量构建，并恢复所有已启用服务 |
| `./dev restart` | 构建成功后安全重启全部服务 |
| `./dev restart backend` | 只重启 Rust 后端和 Python sidecar |
| `./dev restart frontend` | 只重启 Vite 前端 |
| `./dev stop` | 精确停止本仓库进程 |
| `./dev status --json` | 输出 PID、URL、健康状态和依赖状态 |
| `./dev doctor --deep --json` | 执行完整环境与能力诊断 |
| `./dev repair browser` | 重新安装并验证项目本地浏览器 |
| `./dev logs backend` | 跟踪后端日志；也支持 `frontend` 和 `python` |

启动后访问：<http://127.0.0.1:5273/>

## 端口分配

| 服务 | 地址 |
|---|---|
| 后端（zk-server） | 127.0.0.1:8082 |
| 前端（Vite） | 127.0.0.1:5273 |
| Python sidecar | Unix Domain Socket |

## 配置说明

所有配置通过根目录 `.env` 文件管理。关键配置分类：

`.env` 只支持空行、`#` 注释和 `KEY=VALUE`；值可以不加引号、使用单引号或双引号。
不支持 `export`、变量插值、命令替换、多行 shell、重定向或续行，配置内容不会由 shell 执行。

| 分类 | 关键变量 |
|---|---|
| 服务器 | `ZK_HOST`、`ZK_PORT`、`ZK_LOG` |
| LLM Provider | `LLM_PROVIDER_{NAME}_API_KEY`，例如 `LLM_PROVIDER_MINIMAX_API_KEY` 和 `LLM_PROVIDER_MINIMAX_TOKEN_PLAN_API_KEY` |
| 默认模型 | `ZK_DEFAULT_MODEL`（默认 `deepseek-v4.1-flash`，按已配置的渠道选择可用模型） |
| Python 侧车 | `ZK_PYTHON_ENABLED`、`BROWSER_TYPE` |
| 功能门控 | `ZK_AGENT_ENABLED`、`ZK_AGENT_WRITE_ENABLED`、`ZK_SHARED_WORKSPACE_ENABLED`、`ZK_AUTO_RESUME_SAFE_TASKS`、`ZK_SWARM_ENABLED` |
| Feature Flags | `ZK_FEATURE_THINKING_MODE`、`ZK_FEATURE_COORDINATOR_MODE` 等 |

完整变量与注释见 [`.env.example`](.env.example)，详细说明见 [配置参考](docs/configuration.md)。

> 不要把 `.env`、真实密钥或访问令牌提交到版本库。

通过 **设置 → API Keys** 保存的 LLM 密钥会热替换并立即生效。手动修改 `.env` 后则需要重启服务加载新配置：

```bash
./dev restart
```

## 预置 MCP 服务

内置目录含 17 个百炼服务、83 个工具。未设置偏好时，服务层开放高德地图、智谱搜索、QwenImage 和 WanVideo，其余 13 个可在 MCP 管理中按需开启。工具还需通过能力开关、凭据、连接和权限检查。已保存的用户选择优先。
另有 [GitHub、Context7、阿里云运维接入](docs/configuration.md#外部-mcp-服务)，需独立配置并启用。
没有配置百炼 API Key 时会跳过远端连接，不影响核心对话、代码编辑和本地工具使用。

| MCP 服务 | 传输 | 能力 | 工具数 |
|---|---|---|---:|
| 高德地图 | SSE | 地理编码、IP 定位、天气、搜索、距离与四类路线规划等 | 13 |
| 千问图像生成（QwenImage） | HTTP | 文生图、单图编辑、多图融合 | 3 |
| 万相视频生成（WanVideo） | HTTP | 文生视频、图生视频、数字人、首尾帧视频及结果查询 | 8 |
| OneKey 新闻查询 | HTTP | 频道、热榜、按频道或标题检索新闻 | 3 |
| OneKey 得理法律数据 | HTTP | 法规与类案检索 | 2 |
| OneKey 上奇企业工商 | HTTP | 企业匹配、工商、股东、人员、投资、分支、联系方式 | 7 |
| OneKey 文本内容审核 | HTTP | 违规、推广、辱骂、低质和广告法风险审核 | 1 |
| `zhipu-websearch` | SSE | 智谱联网搜索 Pro | 1 |
| 东方财富妙想 | HTTP | 股票行情、公告、研报、财务、资金与市场数据查询 | 11 |
| 企业知识产权 | HTTP | 企业知识产权信息查询 | 1 |
| 万方文献 | HTTP | 学术文献检索与详情查询 | 2 |
| arXiv 论文 | SSE | 论文搜索、详情、作者与分类查询 | 4 |
| 1688 选品 | HTTP | 商品选品与货源查询 | 1 |
| 物流快递 | SSE | 快递物流查询与轨迹跟踪 | 2 |
| 贵金属行情 | HTTP | 黄金、白银等贵金属行情与市场数据 | 6 |
| 连锁商业 / 茶饮洞察 | HTTP | 连锁品牌、门店、商圈与茶饮市场洞察 | 8 |
| 旅游洞察 | HTTP | 景区、客流、酒店与旅游市场数据分析 | 10 |

使用这些服务前，需要在 **设置 → API Keys** 配置普通 DashScope 密钥，或在 `.env`
中设置 `LLM_PROVIDER_DASHSCOPE_API_KEY`，并在百炼控制台开通相应 MCP 能力。部分服务
调用可能产生费用，具体以百炼控制台为准。注册表路径为
[`configuration/mcp/mcp_capability_registry.json`](configuration/mcp/mcp_capability_registry.json)，
也可以通过 `MCP_REGISTRY_PATH` 覆盖。手动修改密钥或注册表后执行 `./dev restart`。

## 开发者指南

### 测试

```bash
# 日常回归：诊断 + 前端 + Python + zk-server 单元测试
./dev test quick

# 完整本地门禁（需要 cargo-deny 和 gitleaks）
./dev test full

# 真实 Playwright 浏览器测试
./dev test browser
```

需要定向调试时，可分别执行 `cargo test --workspace --locked`、
`cd frontend && npm run lint && npm run test:run && npm run build`，或
`cd python-service && .venv/bin/python -m pytest --cov=src --cov-fail-under=70`。

### 代码质量

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
```

更多本地门禁与开发流程见 [本地开发](docs/dev-run.md) 和 [贡献指南](CONTRIBUTING.md)。

## 项目结构

| 目录 | 说明 |
|---|---|
| `crates/` | Rust workspace（9 个 crate） |
| `frontend/` | React + Vite 浏览器界面 |
| `python-service/` | FastAPI 能力服务 + CLI |
| `scripts/` | 安装、诊断、契约检查脚本 |
| `docs/` | 架构、安全、配置等文档 |
| `configuration/bootstrap/` | 公开、只读的首次启动演示凭据库（不是用户库） |
| `configuration/mcp/` | MCP 能力注册表 |
| `.env` | 环境配置（本地，不提交到版本库） |
| `dev` | 源码开发统一安装、诊断与生命周期入口 |
| `install-zkcode.command`、`start.sh` / `stop.sh` | 转发到 `./dev` 的兼容入口 |

## 安全说明

- 仅监听 `127.0.0.1`，不支持远程/LAN 访问
- 无容器/VM 沙箱，工具以启动用户权限运行
- 不支持多用户/Docker 部署
- 新会话默认使用 `AUTO_APPROVE`（界面显示为“完全访问权限”）：文件写入、Shell、网络访问及其他工具请求不会逐次弹窗确认，但仍受路径、命令、敏感数据、Hook 和部署边界等系统安全检查约束
- 如需逐项确认，可先创建或选择会话，再打开 **设置 → 常规 → 权限模式**，切换为“默认模式”；只希望先规划、暂不修改文件时可切换为“计划模式”

完整说明见 [安全策略](SECURITY.md)、[安全模型](docs/security-model.md) 和 [数据与隐私](docs/data-and-privacy.md)。

## 已知限制

- 仅支持 Apple Silicon Mac
- 完全干净机器的工具链安装仍需独立发行验收
- Beta 阶段，API 可能变化
- Worktree 提交和合入需显式触发；冲突或清理未确认时保留工作树

## 许可证

Apache License 2.0 — 详见 [LICENSE](LICENSE)。

第三方声明见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
