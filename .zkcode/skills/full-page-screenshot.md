---
name: full-page-screenshot
description: 通过现有浏览器保存网页整页 PNG，检查首尾内容、懒加载和实际产物路径
allowed-tools:
  - WebBrowser
  - Read
arguments:
  - url
  - ready_selector
argument-hint: "url=完整网址 [ready_selector=无空格的CSS选择器]"
when_to_use: 用户希望保存网页长截图、归档当前页面或采集视觉对比基线时
context: inline
user-invocable: true
version: "1.0"
---

# 保存网页长截图

页面 `{{url}}`，可选就绪条件 `{{ready_selector}}`。参数按空白拆分，未替换的参数视为未提供。包含查询参数的网址使用 `url=` 传递，复杂选择器从原对话核对。只访问授权的 HTTP(S) 地址，避免在地址、截图和报告中暴露凭据。先核对允许保存的区域与敏感内容。

1. 使用当前可用的 `WebBrowser`。新页面用独立 `session_id` 执行 `navigate`。若用户指定现有浏览器会话，只在已确认归属的会话中观察并截图，不重新导航或改动页面。对已打开页面始终沿用相同 ID，并设置 `strict_session=true`。工具未就绪、会话失效或出现访问限制时如实说明，不另装浏览器或自动切换身份。
2. 根据 `snapshot-semantic` 或局部 `extract_text` 核对当前页与目标内容。用 `wait_for` 配合已确认的 `selector` 和 `state=visible` 等候就绪。若页面仍在加载，先观察关键内容是否稳定。不要把网络空闲当作页面完整的唯一证据。发现登录、验证码或无权保存的内容时暂停，等待用户处理。
3. 执行 `screenshot`，指定 `full_page=true` 并省略 `selector`。传入选择器会改为局部截图。浏览器将 PNG 保存在工作区 `screenshots` 下，返回实际路径及字节数。不要传入自定义输出文件名、视口或字体参数。无法满足用户指定尺寸或命名时说明差异，不移动或覆盖现有文件。
4. 检查保存回执，用 `Read` 打开返回的 PNG，核对标题、首尾标志、文字渲染和缺图。记录实际可见的主题、内容范围以及遮挡或留白。若读取失败，区分“已保存”和“未完成视觉核验”。体积超限时只在用户接受后改为视口或分区截图，明确标明范围。无限列表、虚拟滚动或延迟加载仅能证明已渲染部分。
5. 关闭自己新建的会话（`close_session`）。交付实际路径、已核验范围和影响复用的限制。禁止将截图自动上传或向外部服务转发。
