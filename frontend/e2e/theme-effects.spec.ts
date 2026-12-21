import type { APIRequestContext, Page } from '@playwright/test';
import { test, expect } from './support/production-test';

type Skin = 'spider' | 'galaxy';
const names = { spider: '蜘蛛爬虫', galaxy: '璀璨银河' };
const switches = { spider: '蜘蛛三维动效', galaxy: '银河三维动效' };

async function createSession(request: APIRequestContext) {
  const response = await request.post('/api/sessions', { data: { model: 'dashscope/qwen4-max', permissionMode: 'AUTO_APPROVE' } });
  expect(response.status()).toBe(201);
  const { sessionId } = await response.json() as { sessionId: string };
  return sessionId;
}

async function bindSession(page: Page, sessionId: string) {
  await page.addInitScript(id => sessionStorage.setItem('zkcode.activeSessionId', id), sessionId);
  await page.goto('/');
  await expect(page.getByRole('button', { name: '查看会话详情' })).toContainText('已连接');
}

async function openSession(page: Page, request: APIRequestContext) {
  const sessionId = await createSession(request);
  await bindSession(page, sessionId);
  return sessionId;
}

async function sendMessage(page: Page, text: string) {
  await page.getByRole('textbox', { name: '输入消息' }).fill(text);
  await page.getByRole('button', { name: '发送消息' }).click();
}

const complete = Array.from({ length: 13 }, (_, i) => `分段消息${i + 1}。`).join('') + '回复结束。';
const liveReply = (page: Page) => page.locator('[data-galaxy-streaming="true"]');

async function expectCompleteReply(page: Page) {
  await expect(liveReply(page)).toHaveCount(0);
  await expect(page.locator('[data-galaxy-text]').filter({ hasText: '分段消息1。' })).toHaveText([complete]);
}

async function settings(page: Page) {
  await page.getByRole('button', { name: '外观设置', exact: true }).click();
  await expect(page.getByRole('dialog', { name: '设置', exact: true })).toBeVisible();
}

async function selectTheme(page: Page, mode: Skin, enabled: boolean) {
  await settings(page);
  await page.getByRole('button', { name: names[mode], exact: true }).click();
  const toggle = page.getByRole('switch', { name: switches[mode], exact: true });
  if ((await toggle.getAttribute('aria-checked')) !== String(enabled)) await toggle.click();
  await expect(toggle).toHaveAttribute('aria-checked', String(enabled));
  await page.getByRole('button', { name: '关闭设置', exact: true }).click();
}

// Measure the actual renderer without exposing a production control/debug API.
// Only RAFs scheduled from theme modules are counted; UI/Monaco animations are separate.
async function instrumentGraphics(page: Page) {
  await page.addInitScript(() => {
    const pending = new Set<number>();
    const classified = new WeakMap<FrameRequestCallback, boolean>();
    const contexts: Array<{ canvas: HTMLCanvasElement; lost: boolean; live: Set<unknown> }> = [];
    const intervals: number[] = [];
    let frames = 0, previous = 0;
    const request = window.requestAnimationFrame.bind(window), cancel = window.cancelAnimationFrame.bind(window);
    window.requestAnimationFrame = callback => {
      let owned = classified.get(callback);
      if (owned === undefined) {
        owned = /\/components\/theme\/(spider|galaxy)\//.test(new Error().stack ?? '');
        classified.set(callback, owned);
      }
      let id = 0;
      id = request(now => {
        pending.delete(id);
        if (owned) {
          frames++;
          // Several renderers can share a frame. Record intervals only once per timestamp.
          if (previous && now > previous && intervals.length < 1800) intervals.push(now - previous);
          previous = now;
        }
        callback(now);
      });
      if (owned) pending.add(id);
      return id;
    };
    window.cancelAnimationFrame = id => { pending.delete(id); if (pending.size === 0) previous = 0; cancel(id); };
    const getContext = HTMLCanvasElement.prototype.getContext;
    const seen = new WeakSet<object>();
    HTMLCanvasElement.prototype.getContext = function (this: HTMLCanvasElement, ...args: any[]) {
      const context = Reflect.apply(getContext, this, args) as any;
      if (context && /^webgl/.test(args[0]) && !seen.has(context)) {
        seen.add(context);
        const entry = { canvas: this, lost: false, live: new Set<unknown>() };
        contexts.push(entry);
        this.addEventListener('webglcontextlost', () => { entry.lost = true; entry.live.clear(); });
        this.addEventListener('webglcontextrestored', () => { entry.lost = false; });
        for (const kind of ['Buffer', 'Texture', 'Program', 'Shader', 'Framebuffer', 'Renderbuffer', 'VertexArray']) {
          const create = context[`create${kind}`], remove = context[`delete${kind}`];
          if (typeof create !== 'function' || typeof remove !== 'function') continue;
          context[`create${kind}`] = (...parameters: unknown[]) => {
            const value = Reflect.apply(create, context, parameters);
            if (value) entry.live.add(value);
            return value;
          };
          context[`delete${kind}`] = (...parameters: unknown[]) => {
            entry.live.delete(parameters[0]);
            return Reflect.apply(remove, context, parameters);
          };
        }
      }
      return context;
    } as typeof getContext;
    (window as any).themeMetrics = () => ({
      pending: pending.size, frames, intervals,
      contexts: contexts.map(entry => ({ connected: entry.canvas.isConnected, lost: entry.lost, resources: entry.live.size })),
    });
  });
}

async function metrics(page: Page) {
  return page.evaluate(() => (window as any).themeMetrics()) as Promise<{
    pending: number; frames: number; intervals: number[];
    contexts: Array<{ connected: boolean; lost: boolean; resources: number }>;
  }>;
}

test('themes: defaults stay static, fixed palettes preserve accents, and real cross-tab actions survive', async ({ page, context, request }) => {
  const graphicsRequests: string[] = [];
  page.on('request', request => {
    if (/three|\/theme\/spider\/renderer|\/theme\/galaxy\/controller/.test(request.url())) graphicsRequests.push(request.url());
  });
  await instrumentGraphics(page);
  await openSession(page, request);
  await settings(page);
  await page.getByRole('button', { name: '深色', exact: true }).click();
  const accent = page.getByRole('group', { name: '强调色', exact: true }).getByRole('button').first();
  await accent.click();
  const accentName = await accent.getAttribute('aria-label');
  for (const skin of ['spider', 'galaxy'] as const) {
    await page.getByRole('button', { name: names[skin], exact: true }).click();
    await expect(page.getByRole('button', { name: names[skin], exact: true })).toHaveAttribute('aria-pressed', 'true');
    await expect(page.getByRole('switch', { name: switches[skin] })).toHaveAttribute('aria-checked', 'false');
    await expect(accent).toBeDisabled();
    await expect(page.getByTestId(`${skin}-fx-layer`)).toHaveCount(0);
  }
  await page.getByRole('button', { name: '关闭设置', exact: true }).click();
  const other = await context.newPage();
  await other.goto('/');
  await expect(other.locator('html')).toHaveClass(/galaxy/);
  await settings(other);
  await other.getByRole('button', { name: '浅色', exact: true }).click();
  await expect(page.locator('html')).toHaveClass(/light/);
  // This is the action that replace=true used to erase after receiving a broadcast.
  await settings(page);
  await page.getByRole('button', { name: '深色', exact: true }).click();
  await expect(other.locator('html')).toHaveClass(/dark/);
  await expect(page.getByRole('button', { name: accentName!, exact: true })).toBeEnabled();
  await expect(page.getByRole('button', { name: accentName!, exact: true }).locator('svg')).toHaveCount(1);
  await page.getByRole('button', { name: '跟随系统', exact: true }).click();
  await expect(page.getByRole('button', { name: '跟随系统', exact: true })).toHaveAttribute('aria-pressed', 'true');
  expect(graphicsRequests).toEqual([]);
  expect((await metrics(page)).contexts).toEqual([]);
  expect((await metrics(page)).pending).toBe(0);
  await other.close();
});

for (const skin of ['spider', 'galaxy'] as const) {
  test(`themes: ${skin} real WebGL, selection, reduced motion and repeated disposal`, async ({ page, request }) => {
    await instrumentGraphics(page);
    await openSession(page, request);
    const counts: number[] = [];
    const polls: string[] = [];
    page.on('request', request => { if (/\/api\/runs\//.test(request.url())) polls.push(request.url()); });
    for (let cycle = 0; cycle < 3; cycle++) {
      await selectTheme(page, skin, true);
      const layer = page.getByTestId(`${skin}-fx-layer`);
      await expect(layer).toHaveAttribute('data-state', 'ready');
      await expect.poll(async () => (await metrics(page)).frames).toBeGreaterThan(cycle * 3 + 3);
      const input = page.getByRole('textbox', { name: '输入消息' });
      await input.fill('保留中文输入与选区');
      await input.evaluate((element: HTMLTextAreaElement) => {
        element.dispatchEvent(new CompositionEvent('compositionstart', { bubbles: true, data: '中文' }));
        element.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', isComposing: true, bubbles: true }));
        element.dispatchEvent(new CompositionEvent('compositionend', { bubbles: true, data: '中文' }));
        element.setSelectionRange(2, 6);
      });
      await expect(input).toHaveValue('保留中文输入与选区');
      expect(await input.evaluate((element: HTMLTextAreaElement) => element.value.slice(element.selectionStart, element.selectionEnd))).toBe('中文输入');
      await input.fill('');
      if (cycle === 0) {
        // Playwright forces foreground visibility even for background tabs. Drive
        // its visibility boundary explicitly, while keeping the real GPU/RAF alive.
        await page.evaluate(() => {
          Object.defineProperty(document, 'hidden', { configurable: true, value: true });
          Object.defineProperty(document, 'visibilityState', { configurable: true, value: 'hidden' });
          document.dispatchEvent(new Event('visibilitychange'));
        });
        await expect.poll(async () => (await metrics(page)).pending).toBe(0);
        const paused = (await metrics(page)).frames;
        await page.waitForTimeout(250);
        expect((await metrics(page)).frames).toBe(paused);
        await page.evaluate(() => {
          delete (document as any).hidden;
          delete (document as any).visibilityState;
          document.dispatchEvent(new Event('visibilitychange'));
        });
        await expect.poll(async () => (await metrics(page)).frames).toBeGreaterThan(paused);
        await page.screenshot({ path: test.info().outputPath(`${skin}-desktop.png`) });
        await page.setViewportSize({ width: 390, height: 844 });
        await expect(input).toBeVisible();
        await page.screenshot({ path: test.info().outputPath(`${skin}-narrow.png`) });
        await page.setViewportSize({ width: 1280, height: 900 });
        await page.emulateMedia({ reducedMotion: 'reduce' });
        await expect(layer).toHaveCount(0);
        await expect.poll(async () => (await metrics(page)).pending).toBe(0);
        await settings(page);
        await expect(page.getByRole('switch', { name: switches[skin] })).toHaveAttribute('aria-checked', 'true');
        await page.getByRole('button', { name: '关闭设置', exact: true }).click();
        await page.emulateMedia({ reducedMotion: 'no-preference' });
        await expect(layer).toHaveAttribute('data-state', 'ready');
      }
      counts.push((await metrics(page)).contexts.filter(entry => entry.connected).reduce((total, entry) => total + entry.resources, 0));
      await selectTheme(page, skin, false);
      await expect(layer).toHaveCount(0);
      await expect.poll(async () => (await metrics(page)).pending).toBe(0);
      await expect.poll(async () => (await metrics(page)).contexts.every(entry => !entry.connected && (entry.lost || entry.resources === 0))).toBe(true);
    }
    const pollCount = polls.length;
    await page.waitForTimeout(1300); // one complete observer polling period after disposal
    expect(polls).toHaveLength(pollCount);
    const recorded = await metrics(page);
    expect(recorded.frames).toBeGreaterThan(3);
    expect(counts.every(count => count > 0)).toBe(true);
    await test.info().attach(`${skin}-resources`, { body: JSON.stringify({ counts, ...recorded }, null, 2), contentType: 'application/json' });
    await page.reload();
    await expect(page.getByTestId(`${skin}-fx-layer`)).toHaveCount(0);
  });

  test(`themes: ${skin} WebGL failure and context loss leave chat usable`, async ({ page, request, context }) => {
    await openSession(page, request);
    await selectTheme(page, skin, true);
    const layer = page.getByTestId(`${skin}-fx-layer`);
    await expect(layer).toHaveAttribute('data-state', 'ready');
    await layer.locator('canvas').evaluate((canvas: HTMLCanvasElement) => {
      const gl = canvas.getContext('webgl2');
      const extension = gl?.getExtension('WEBGL_lose_context');
      if (!extension) throw new Error('Real Chromium WEBGL_lose_context is required');
      extension.loseContext();
    });
    await expect(layer).toHaveAttribute('data-state', 'fallback');
    await page.getByRole('textbox', { name: '输入消息' }).fill('context loss keeps the composer');
    await expect(page.getByRole('textbox', { name: '输入消息' })).toHaveValue('context loss keeps the composer');
    const unavailable = await context.newPage();
    const graphicsRequests: string[] = [];
    unavailable.on('request', request => {
      if (/three|\/theme\/spider\/renderer|\/theme\/galaxy\/controller/.test(request.url())) graphicsRequests.push(request.url());
    });
    await unavailable.emulateMedia({ reducedMotion: 'reduce' });
    await unavailable.addInitScript(() => {
      const original = HTMLCanvasElement.prototype.getContext;
      HTMLCanvasElement.prototype.getContext = function (this: HTMLCanvasElement, ...args: any[]) {
        return /^webgl/.test(args[0]) ? null : Reflect.apply(original, this, args);
      } as typeof original;
    });
    await unavailable.goto('/');
    await expect(unavailable.getByRole('textbox', { name: '输入消息' })).toBeVisible();
    await expect(unavailable.getByTestId(`${skin}-fx-layer`)).toHaveCount(0);
    expect(graphicsRequests).toEqual([]);
    await unavailable.emulateMedia({ reducedMotion: 'no-preference' });
    await expect(unavailable.getByTestId(`${skin}-fx-layer`)).toHaveAttribute('data-state', 'fallback');
    await unavailable.getByRole('textbox', { name: '输入消息' }).fill('No WebGL still accepts input');
    await expect(unavailable.getByRole('textbox', { name: '输入消息' })).toHaveValue('No WebGL still accepts input');
    await unavailable.close();
  });
}

test('themes: live Rust deltas render before completion and drive Galaxy compose', async ({ page, request }) => {
  await openSession(page, request);
  await selectTheme(page, 'galaxy', true);
  await expect(page.getByTestId('galaxy-fx-layer')).toHaveAttribute('data-state', 'ready');
  await sendMessage(page, 'theme-stream-regression');
  const live = liveReply(page).filter({ hasText: '分段消息1。' });
  await expect(live).toBeVisible();
  await expect(page.locator('#galaxy-canvas')).toHaveAttribute('data-phase', 'compose');
  await expect(live).toContainText('分段消息5。');
  await expect(live).not.toContainText('回复结束。');
  await expect(page.locator('#galaxy-canvas')).toHaveAttribute('data-phase', 'complete');
  await expectCompleteReply(page);
  await page.reload();
  await expectCompleteReply(page);
});

test('chat: the native tool segment appears once and the next reply streams separately', async ({ page, request }) => {
  await openSession(page, request);
  await page.getByRole('tab', { name: '完整过程', exact: true }).click();
  await sendMessage(page, 'theme-tool-regression theme-stream-regression');
  await expect(liveReply(page)).toContainText('分段消息1。');
  const read = page.locator('.tool-call-block[data-tool-use-id="theme_read_1"]');
  await expect(read).toHaveCount(1);
  await expect(liveReply(page)).toContainText('分段消息5。');
  await expectCompleteReply(page);
  await expect(read).toHaveCount(1);
});

test('chat: reloading a text-only Run resumes live text without an internal tool', async ({ page, request }) => {
  await openSession(page, request);
  await sendMessage(page, 'theme-stream-regression');
  await expect(liveReply(page)).toContainText('分段消息1。');
  await page.reload();
  await expect(liveReply(page)).toContainText('分段消息');
  await expect(page.getByRole('button', { name: '停止当前任务' })).toBeVisible();
  await expect(page.getByRole('log', { name: '对话消息' })).not.toContainText('RunToolScope');
  await expectCompleteReply(page);
});

test('chat: a busy rejection goes only to the second tab and leaves the first reply intact', async ({ page, request, context }) => {
  const sessionId = await openSession(page, request);
  const saved = '来自脚本 Provider 的持久化回复';
  await sendMessage(page, 'first question');
  await expect(page.getByText(saved, { exact: true })).toBeVisible();
  const second = await context.newPage();
  await bindSession(second, sessionId);
  await expect(second.getByText(saved, { exact: true })).toBeVisible();
  await sendMessage(page, 'theme-stream-regression');
  await expect(liveReply(page)).toContainText('分段消息1。');
  await sendMessage(second, 'second tab question');
  const busy = '当前会话正在处理中';
  await expect(second.getByText(busy).first()).toBeVisible();
  await expect(liveReply(page)).toContainText('分段消息5。');
  await expect(liveReply(page)).toContainText('分段消息1。');
  await expect(page.getByRole('button', { name: '停止当前任务' })).toBeVisible();
  await expect(page.getByText(busy)).toHaveCount(0);
  await expectCompleteReply(page);
  await expectCompleteReply(second);
  await expect(second.getByRole('log', { name: '对话消息' })).not.toContainText('second tab question');
});

test('chat: first WebSocket bind during a second REST Run keeps its prompt and live status', async ({ page, request, baseURL }) => {
  const sessionId = await createSession(request);
  const query = async (prompt: string) => {
    const response = await request.post('/api/query', {
      headers: { Origin: baseURL! }, data: { sessionId, prompt, tools: ['Read'] },
    });
    expect(response.status()).toBe(200);
    const outcome = await response.json();
    expect(outcome.stopReason).toBe('end_turn');
    return outcome;
  };
  const first = await query('theme-tool-regression offline first');
  expect(first.toolCalls).toMatchObject([{ tool: 'Read', isError: false }]);
  const prompt = 'theme-stream-regression offline second';
  // Both queries start without a subscriber. Bind only once B's user message
  // is durable, so replay of A could overwrite B if the snapshot is ignored.
  const checkDuringRun = async () => {
    await expect.poll(async () => {
      const response = await request.get(`/api/sessions/${sessionId}/messages?limit=10`);
      expect(response.ok()).toBe(true);
      const { messages } = await response.json();
      return messages.at(-1);
    }).toMatchObject({ type: 'user', content: [{ type: 'text', text: prompt }] });
    await bindSession(page, sessionId);
    await expect(liveReply(page)).toContainText('分段消息');
    await expect(page.getByRole('button', { name: '停止当前任务' })).toBeVisible();
    await expect(page.locator('.user-message-bubble').filter({ hasText: prompt })).toBeVisible();
  };
  await Promise.all([query(prompt), checkDuringRun()]);
  await expectCompleteReply(page);
  await expect(page.locator('.turn-card')).toHaveCount(2);
});

test('themes: Mermaid follows live system changes and restores the correct cached palette', async ({ page, request }) => {
  await page.emulateMedia({ colorScheme: 'light' });
  await openSession(page, request);
  async function choose(name: string) {
    await settings(page);
    await page.getByRole('button', { name, exact: true }).click();
    await page.getByRole('button', { name: '关闭设置', exact: true }).click();
  }
  await choose('跟随系统');
  await page.getByRole('textbox', { name: '输入消息' }).fill('visual-regression-chart');
  await page.getByRole('button', { name: '发送消息' }).click();
  const node = page.getByTestId('mermaid-block').locator('svg.flowchart .node rect').first();
  await expect(node).toHaveCSS('fill', 'rgb(255, 255, 255)');
  await page.emulateMedia({ colorScheme: 'dark' });
  await expect(node).toHaveCSS('fill', 'rgb(30, 36, 48)');
  await choose('浅色');
  await expect(node).toHaveCSS('fill', 'rgb(255, 255, 255)');
  await choose('跟随系统');
  await expect(node).toHaveCSS('fill', 'rgb(30, 36, 48)');
  await page.emulateMedia({ colorScheme: 'light' });
  await expect(node).toHaveCSS('fill', 'rgb(255, 255, 255)');
});

test('themes: real Rust Read events drive the mounted Galaxy and recovery stays silent', async ({ page, request }) => {
  const sessionId = await openSession(page, request);
  await selectTheme(page, 'galaxy', true);
  await expect(page.getByTestId('galaxy-fx-layer')).toHaveAttribute('data-state', 'ready');
  await page.evaluate(async () => {
    const path = '/src/components/theme/runtime/observer.ts';
    const { createVisualRuntimeObserver } = await import(/* @vite-ignore */ path);
    (window as any).themeSignals = [];
    (window as any).themeProbe = createVisualRuntimeObserver((signal: unknown) => (window as any).themeSignals.push(signal));
  });
  await page.waitForTimeout(1200); // establish the same silent baseline as the mounted renderer
  await page.getByRole('textbox', { name: '输入消息' }).fill('theme-tool-regression 请读取测试文件');
  await page.getByRole('button', { name: '发送消息' }).click();
  await expect(page.getByText('主题工具验证完成', { exact: true })).toBeVisible({ timeout: 60_000 });
  await expect.poll(() => page.evaluate(() => (window as any).themeSignals.some((signal: any) => signal.phase === 'complete'))).toBe(true);
  const signals = await page.evaluate(() => (window as any).themeSignals as Array<{ phase: string; runId?: string; toolUseId?: string }>);
  const response = await request.get(`/api/runs/session/${sessionId}?limit=10`, { headers: { 'X-Session-Id': sessionId } });
  expect(response.ok()).toBe(true);
  const [run] = await response.json();
  expect(run.status).toBe('completed');
  expect(['confirmed', 'notRequired']).toContain(run.cleanupStatus);
  expect(signals.some(signal => signal.phase === 'executing' && signal.toolUseId === 'theme_read_1' && signal.runId === run.id)).toBe(true);
  expect(signals.some(signal => signal.phase === 'succeeded' && signal.toolUseId === 'theme_read_1' && signal.runId === run.id)).toBe(true);
  const events = await request.get(`/api/runs/${run.id}/events?afterSeq=0&limit=500`, { headers: { 'X-Session-Id': sessionId } });
  expect(events.ok()).toBe(true);
  const eventBody = await events.json();
  await test.info().attach('real-runtime-signals', { body: JSON.stringify({ run, signals, events: eventBody }, null, 2), contentType: 'application/json' });
  await expect(page.locator('#galaxy-canvas')).toHaveAttribute('data-phase', 'complete');
  await page.reload();
  await expect(page.getByRole('button', { name: '查看会话详情' })).toContainText('已连接');
  await expect(page.getByTestId('galaxy-fx-layer')).toHaveAttribute('data-state', 'ready');
  await page.waitForTimeout(1200);
  await expect(page.locator('#galaxy-canvas')).not.toHaveAttribute('data-phase', 'complete');
  await selectTheme(page, 'galaxy', false);
  await page.getByRole('button', { name: '查看会话详情' }).click();
  const report = page.getByRole('dialog', { name: '会话详情' }).getByRole('region', { name: '最近一次任务' });
  await report.getByRole('button', { name: '最近工具记录 · 共 1 条' }).click();
  const call = report.getByRole('listitem').filter({ has: page.getByText('Read', { exact: true }) });
  await expect(call).toContainText('已成功');
  await expect(call).toContainText(/清理已确认|无需清理/);
  await expect(call).toContainText('主任务');
});

test('themes: real Rust failure never plays Galaxy success', async ({ page, request }) => {
  const sessionId = await openSession(page, request);
  await selectTheme(page, 'galaxy', true);
  await expect(page.getByTestId('galaxy-fx-layer')).toHaveAttribute('data-state', 'ready');
  await page.waitForTimeout(1200);
  // The local provider rejects this request for Qwen; no real supplier is called.
  await page.getByRole('textbox', { name: '输入消息' }).fill('effort-wire-regression');
  await page.getByRole('button', { name: '发送消息' }).click();
  await expect(page.locator('#galaxy-canvas')).toHaveAttribute('data-phase', 'error', { timeout: 60_000 });
  const response = await request.get(`/api/runs/session/${sessionId}?limit=10`, { headers: { 'X-Session-Id': sessionId } });
  const [run] = await response.json();
  expect(run.status).toBe('failed');
  await selectTheme(page, 'galaxy', false);
});
