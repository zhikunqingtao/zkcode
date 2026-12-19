# Kimi K3.1 Pro 历史验证与 Highspeed 复测说明

下表记录 2026-10-24（Asia/Shanghai）的原版 Pro 验证。2026-12-19 已对照 `zhikuncode` 的 `64fdef64` 和 `d506c32c` 核对 Highspeed。当前两个渠道的默认 ID 分别为 `kimi-k3.1-pro-highspeed` 和 `k3.1-pro-highspeed`。本轮通过本机模拟服务验证请求格式、工具调用历史回填、图片编码和路由，没有向真实供应商发送请求。原版 Pro 的可用性和余额记录只适用于原测试日期。

## 2026-10-24 原版 Pro

| 入口 | 新模型 ID | Endpoint | 真实结果 |
| --- | --- | --- | --- |
| Kimi K3.1 Pro | `kimi-k3.1-pro` | `https://api.moonshot.cn/v1` | `/models` 确认可用；推理请求因账户余额不足返回 429 |
| Kimi K3.1 Pro（订阅） | `k3.1-pro` | `https://api.kimi.com/coding/v1` | 流式、工具往返、图片识别全部通过 |

### 当时的行为

- 两个新入口始终开启思考，默认 `reasoning_effort=max`；允许显式 `low/high/max`。请求开关不关闭 K3.1 Pro 思考。
- 按用户要求，直接使用新模型 ID，不添加历史会话、旧默认配置或旧模型 ID 的迁移和别名兼容。
- 上下文为 1,048,576 tokens。应用输出预算保留 131,072，实际引擎另有输出预算限制；该值并非官方允许的最高输出设置。
- 两条通道均将图片转为 base64；普通版使用 `max_completion_tokens`，订阅版使用 `max_tokens`。
- 本次没有提交、推送或部署代码。

### 当时的验证结果

本地结果按移除兼容层后重新验证。请求协议没有改动，真实测试沿用本次接入时的结果，未重复发送计费请求。

| 验证 | 结果 |
| --- | --- |
| `cargo test -p zk-llm --lib` | 232 通过 |
| `cargo test -p zk-llm --test provider_routing_wire` | 12 通过 |
| `cargo test -p zk-server --lib api::llm_keys::tests` | 19 通过 |
| `cargo test -p zk-server --test config_models_api` | 12 通过 |
| 前端 authorizedSession | 8 通过 |
| 前端 TypeScript 检查、改动文件 rustfmt、git diff --check | 通过 |
| 真实订阅版测试 | 3 通过，实际发出 4 次请求 |
| 真实普通版测试 | 3 次请求均为 HTTP 429；独立诊断确认为余额不足 |

订阅版请求均收到非空思考增量、终态和 token 用量：文本探针返回指定标记；工具调用产生合法参数并在原样回填思考后返回工具提供的随机样式代码；合成 PNG 正确识别为左蓝右红。测试只发送合成内容，每次请求上限 2,048 tokens / 90 秒，没有重试或切换到其他 provider。

普通版错误类型为 `exceeded_current_quota_error`，服务端明确说明账户因余额不足暂停。没有将该结果记作通过；充值或恢复账户额度后，需重新执行普通版测试。

## 2026-12-19 复测入口

当前默认 Highspeed 两条渠道使用 `reasoning_effort=max`，按量渠道省略 `thinking`，订阅渠道发送 `thinking.type=enabled`。本地继续保留原有可选型号，配置覆盖规则见[双渠道说明](../configuration.md#kimi-双渠道)。

以下命令会访问真实服务并可能计费。每个选中的渠道只提供一个测试密钥。

```sh
# 复测上表的原版 Pro
python3 scripts/parity/run-kimi-k31-smoke.py --env-file /path/to/.env --variant pro
# 仅复测原版 Pro 按量渠道
python3 scripts/parity/run-kimi-k31-smoke.py --env-file /path/to/.env --variant pro --route moonshot
# 独立验证当前 Highspeed 双渠道
python3 scripts/parity/run-kimi-k31-smoke.py --env-file /path/to/.env --variant highspeed
```

脚本将 `.env` 当作数据，仅提取所选通道的允许密钥，不执行文件内容。测试缺少密钥时失败，普通 CI 默认忽略真实网络测试。

2026-10-24 的首轮编译遇到 Command Line Tools SDK 与 Xcode 链接器版本不匹配。当时只为测试进程指定 Xcode 自带的匹配 SDK，保留了系统设置。

原版 Pro 的历史记录引用了[官方接入说明](https://platform.kimi.com/docs/guide/kimi-k3-1-pro-quickstart)和[美元计价说明](https://platform.moonshot.ai/docs/pricing/chat)，并记载当时通过认证的 `/models` 接口核实两条原版通道的模型 ID、上下文与推理档位。
