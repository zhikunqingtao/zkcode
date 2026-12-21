import { test, expect } from './support/production-test';

// Capturing the entire unbundled Monaco ESM dependency graph stalls Playwright's
// trace shutdown. Keep the actual editor assertions and screenshots; all chat,
// GPU lifecycle and runtime tests retain the normal trace policy.
test.use({ trace: 'off' });
test('themes: actual Monaco and ANSI output follow Spider and Galaxy palettes', async ({ page, request }) => {
  const response = await request.post('/api/sessions', { data: { model: 'dashscope/qwen4-max' } });
  expect(response.status()).toBe(201);
  const { sessionId } = await response.json();
  await page.addInitScript(id => sessionStorage.setItem('zkcode.activeSessionId', id), sessionId);
  await page.goto('/');
  await expect(page.getByRole('button', { name: '查看会话详情' })).toContainText('已连接');
  // Mount the production components in a bounded validation surface. This does
  // not open a project file, start a terminal process, or mutate an execution Store.
  await page.evaluate(async () => {
    const reactPath = '/node_modules/.vite/deps/react.js';
    const domPath = '/node_modules/.vite/deps/react-dom_client.js';
    const terminalPath = '/src/components/common/TerminalOutput.tsx';
    const monacoPath = '/node_modules/monaco-editor/esm/vs/editor/editor.api.js';
    const themePath = '/src/styles/zkMonaco.ts';
    const [reactModule, domModule, { TerminalOutput }, monaco, themes] = await Promise.all([
      import(/* @vite-ignore */ reactPath), import(/* @vite-ignore */ domPath),
      import(/* @vite-ignore */ terminalPath), import(/* @vite-ignore */ monacoPath), import(/* @vite-ignore */ themePath),
    ]);
    const React = reactModule.default ?? reactModule;
    const { createRoot } = domModule.default ?? domModule;
    const surface = document.createElement('div');
    surface.dataset.testid = 'theme-editor-fixture';
    surface.style.cssText = 'position:fixed;top:100px;left:340px;right:30px;height:260px;z-index:5;background:var(--v2-bg-surface)';
    const editorHost = document.createElement('div');
    editorHost.style.height = '150px';
    const terminalHost = document.createElement('div');
    surface.append(editorHost, terminalHost);
    document.body.append(surface);
    themes.ensureZkMonacoThemes(monaco);
    const editor = monaco.editor.create(editorHost, { value: 'const localTheme = "readable";', language: 'plaintext', theme: themes.zkMonacoTheme(), minimap: { enabled: false }, automaticLayout: true });
    const root = createRoot(terminalHost);
    root.render(React.createElement(TerminalOutput, { content: '\u001b[31merror\u001b[0m \u001b[36minfo\u001b[0m' }));
    (window as any).disposeThemeEditor = () => { editor.dispose(); root.unmount(); surface.remove(); };
  });
  try {
    for (const skin of ['spider', 'galaxy'] as const) {
      await page.getByRole('button', { name: '外观设置', exact: true }).click();
      await page.getByRole('button', { name: skin === 'spider' ? '蜘蛛爬虫' : '璀璨银河', exact: true }).click();
      await expect(page.getByRole('switch', { name: skin === 'spider' ? '蜘蛛三维动效' : '银河三维动效' })).toHaveAttribute('aria-checked', 'false');
      await page.getByRole('button', { name: '关闭设置', exact: true }).click();
      const fixture = page.getByTestId('theme-editor-fixture');
      await expect(fixture.locator('.monaco-editor').first()).toBeVisible();
      await expect(fixture.locator('.monaco-editor-background').first()).toHaveCSS('background-color', skin === 'spider' ? 'rgb(5, 7, 12)' : 'rgb(6, 13, 27)');
      await expect(fixture.locator('.terminal-output')).toContainText('error info');
      const colors = await fixture.locator('.terminal-output span').evaluateAll(elements => elements.map(element => getComputedStyle(element).color));
      expect(colors).toHaveLength(2);
      expect(colors[0]).not.toBe(colors[1]);
      await page.screenshot({ path: test.info().outputPath(`${skin}-monaco-ansi.png`) });
    }
  } finally {
    await page.evaluate(() => (window as any).disposeThemeEditor());
  }
});
