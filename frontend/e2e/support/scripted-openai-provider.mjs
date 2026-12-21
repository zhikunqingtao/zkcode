import http from 'node:http';

const port = Number.parseInt(process.env.ZK_E2E_PROVIDER_PORT ?? '', 10);
if (!Number.isInteger(port) || port < 1024 || port > 65535) {
  throw new Error('ZK_E2E_PROVIDER_PORT must be an isolated non-privileged port');
}

const answer = '来自脚本 Provider 的持久化回复';

function writeJson(response, status, payload) {
  response.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
  response.end(JSON.stringify(payload));
}

const server = http.createServer((request, response) => {
  if (request.method === 'GET' && request.url === '/health') {
    writeJson(response, 200, { status: 'ok' });
    return;
  }
  if (request.method !== 'POST' || request.url !== '/v1/chat/completions') {
    writeJson(response, 404, { error: { message: 'fixture route not found' } });
    return;
  }

  const chunks = [];
  request.on('data', chunk => chunks.push(chunk));
  request.on('end', () => {
    let body;
    try {
      body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
    } catch {
      writeJson(response, 400, { error: { message: 'invalid JSON request' } });
      return;
    }
    if (!['qwen4-max', 'deepseek-flash'].includes(body.model) || body.stream !== true
        || !Array.isArray(body.messages)) {
      writeJson(response, 422, { error: { message: 'unexpected fixture request shape' } });
      return;
    }

    const isEffortProbe = body.messages.some(message => message.role === 'user' && JSON.stringify(message.content).includes('effort-wire-regression'));
    if (isEffortProbe && (body.model !== 'deepseek-flash' || body.reasoning_effort !== 'low' || body.thinking?.type !== 'enabled')) {
      writeJson(response, 422, { error: { message: 'explicit low effort must reach the supported DeepSeek wire' } }); return;
    }
    const isSummary = body.messages.some(message => message.role === 'system' && typeof message.content === 'string' && message.content.includes('历史交接整理器'));
    if (isSummary && body.tools?.length) { writeJson(response, 422, { error: { message: 'summary must be tool-free' } }); return; }
    const isThemeTool = !isSummary && body.messages.some(message => message.role === 'user' && JSON.stringify(message.content).includes('theme-tool-regression'));
    const themeToolResult = body.messages.find(message => message.role === 'tool' && message.tool_call_id === 'theme_read_1');
    if (isThemeTool && themeToolResult && !JSON.stringify(themeToolResult.content).includes('isolated-theme-evidence')) {
      writeJson(response, 422, { error: { message: 'theme fixture requires a real successful Read result' } }); return;
    }
    if (isThemeTool && !themeToolResult && !body.tools?.some(tool => tool.function?.name === 'Read')) {
      writeJson(response, 422, { error: { message: 'theme fixture requires the authorized Read tool' } }); return;
    }
    const isVisual = body.messages.some(message => message.role === 'user' && JSON.stringify(message.content).includes('visual-regression-chart'));
    const visualAnswer = '图表与公式回归\n\n```mermaid\nflowchart LR\n A[输入] --> B["$$x^2$$"] --> C[完成]\n```';
    const output = isSummary ? JSON.stringify({ schemaVersion: 2, items: [{ section: 'changes', content: '脚本 Provider 验证的历史摘要', status: 'recorded', evidence: ['i1'] }] }) : isThemeTool ? '主题工具验证完成' : isVisual ? visualAnswer : answer;
    response.writeHead(200, {
      'cache-control': 'no-cache',
      'content-type': 'text/event-stream; charset=utf-8',
      connection: 'keep-alive',
    });
    if (!isSummary && body.messages.some(message =>
      message.role === 'user' && JSON.stringify(message.content).includes('interrupted-stream-regression'))) {
      // A valid delta followed by EOF, without finish_reason or [DONE].
      const delta = { content: '已收到的部分回答' };
      response.end(`data: ${JSON.stringify({ choices: [{ index: 0, delta, finish_reason: null }] })}\n\n`);
      return;
    }
    // A prompt can request both fixtures. First require the real Read result,
    // then keep the subsequent assistant text streaming for browser assertions.
    if (!isSummary && (!isThemeTool || themeToolResult)
        && body.messages.some(message => message.role === 'user' && JSON.stringify(message.content).includes('theme-stream-regression'))) {
      // Keep the stream open through multiple paints and runtime observation ticks.
      let index = 0;
      const timer = setInterval(() => {
        index += 1;
        const content = index === 14 ? '回复结束。' : `分段消息${index}。`;
        response.write(`data: ${JSON.stringify({ choices: [{ delta: { content }, finish_reason: null }] })}\n\n`);
        if (index === 14) {
          clearInterval(timer);
          response.write(`data: ${JSON.stringify({ choices: [{ delta: {}, finish_reason: 'stop' }], usage: { prompt_tokens: 13, completion_tokens: 83 } })}\n\n`);
          response.end('data: [DONE]\n\n');
        }
      }, 300);
      response.once('close', () => clearInterval(timer));
      return;
    }
    const checkpoint = !isSummary && body.messages.some(message =>
      message.role === 'user' && JSON.stringify(message.content).includes('checkpoint-keyboard-regression'));
    const read = body.messages.find(message => message.role === 'tool' && message.tool_call_id === 'checkpoint_read');
    const edited = body.messages.some(message => message.role === 'tool' && message.tool_call_id === 'checkpoint_edit');
    if ((isThemeTool && !themeToolResult) || (checkpoint && !edited)) {
      const [id, name, input] = !checkpoint ? ['theme_read_1', 'Read', { file_path: 'theme-evidence.txt' }]
        : !read ? ['checkpoint_read', 'Read', { file_path: 'checkpoint.txt' }]
        : ['checkpoint_edit', 'Edit', { file_path: 'checkpoint.txt', old_string: 'checkpoint-before', new_string: 'after' }];
      const delta = { tool_calls: [{ index: 0, id, type: 'function', function: { name, arguments: JSON.stringify(input) } }] };
      response.write(`data: ${JSON.stringify({ choices: [{ delta, finish_reason: null }] })}\n\n`);
      response.write(`data: ${JSON.stringify({ choices: [{ delta: {}, finish_reason: 'tool_calls' }], usage: { prompt_tokens: 13, completion_tokens: 8 } })}\n\n`);
      response.end('data: [DONE]\n\n');
      return;
    }
    response.write(`data: ${JSON.stringify({
      choices: [{ delta: { content: output }, finish_reason: null }],
    })}\n\n`);
    response.write(`data: ${JSON.stringify({
      choices: [{ delta: {}, finish_reason: 'stop' }],
      usage: { prompt_tokens: 13, completion_tokens: 8, prompt_tokens_details: { cached_tokens: 4 } },
    })}\n\n`);
    response.end('data: [DONE]\n\n');
  });
});

server.listen(port, '127.0.0.1');

function shutdown() {
  server.close(() => process.exit(0));
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
