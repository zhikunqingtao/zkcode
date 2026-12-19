/**
 * Offline browser regression for message reading surfaces.
 * npm run test:theme-regression
 *
 * Bundles the real renderers and full styles in memory, replacing only stores.
 * No application server, API, user storage or host clipboard is used. HTTP(S)
 * requests are blocked; failure screenshots go to a temporary directory.
 */
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createRequire } from 'node:module';
import { chromium, expect } from '@playwright/test';
import postcss from 'postcss';
import tailwindcss from '@tailwindcss/postcss';

const frontend = fileURLToPath(new URL('../../', import.meta.url));
const require = createRequire(import.meta.url);
// Use Vite's installed build dependency rather than downloading another tool.
const esbuild = createRequire(require.resolve('vite/package.json'))('esbuild');
const configMock = `
import {useSyncExternalStore} from 'react';
let state={theme:{mode:'light',accentColor:'#12967F',inkHavocFx:{cinematic:false,motion:'off',retreat:false}}};
const listeners=new Set();
const subscribe=fn=>{listeners.add(fn);return()=>listeners.delete(fn)};
export function useConfigStore(selector){return useSyncExternalStore(subscribe,()=>selector(state))}
useConfigStore.setState=update=>{state={...state,...update};for(const fn of listeners)fn()};
`;
const bundle = await esbuild.build({
    absWorkingDir: frontend,
    entryPoints: ['tests/browser/theme-fixture.tsx'],
    bundle: true, write: false, format: 'iife', jsx: 'automatic',
    define: { 'process.env.NODE_ENV': '"production"', 'import.meta.env': '{}' },
    alias: { '@': path.join(frontend, 'src') },
    loader: { '.svg': 'dataurl' },
    plugins: [{ name: 'isolated-stores', setup(build) {
        build.onResolve({ filter: /^@\/store\/(configStore|sessionStore)$/ }, args => ({
            path: args.path.endsWith('configStore') ? 'config' : 'session', namespace: 'fixture',
        }));
        build.onLoad({ filter: /.*/, namespace: 'fixture' }, args => ({
            contents: args.path === 'config' ? configMock : 'export const useSessionStore=selector=>selector({sessionId:null});',
            loader: 'js', resolveDir: frontend,
        }));
    } }],
});
const styleDir = path.join(frontend, 'src/styles');
let sourceCss = await fs.readFile(path.join(styleDir, 'globals.css'), 'utf8');
sourceCss += await fs.readFile(path.join(styleDir, 'interface-refinements.css'), 'utf8');
// Compile the same Tailwind 4 entry/config as Vite, with this fixture as an
// explicit additional source. Local imports retain their real file identity.
sourceCss += '\n@source "../../tests/browser/theme-fixture.tsx";';
const css = (await postcss([tailwindcss()]).process(sourceCss, { from: path.join(styleDir, 'globals.css') })).css;
const artifacts = await fs.mkdtemp(path.join(os.tmpdir(), 'zhikuncode-theme-regression-'));
// Match production E2E: use the installed Chrome channel, independently of the
// Python service's separately pinned Playwright browser revision.
const browser = await chromium.launch({ headless: true, channel: 'chrome' });
console.log(`Browser: installed Chrome channel ${browser.version()}`);
let assertions = 0;

// Compute contrast from actual browser styles, compositing translucent surfaces.
async function readColors(locator) {
    return locator.evaluateAll(elements => {
        const canvas = document.createElement('canvas');
        canvas.width = canvas.height = 1;
        const ctx = canvas.getContext('2d');
        const rgba = color => {
            ctx.clearRect(0, 0, 1, 1);
            ctx.fillStyle = color;
            ctx.fillRect(0, 0, 1, 1);
            const [r, g, b, a] = ctx.getImageData(0, 0, 1, 1).data;
            return [r, g, b, a / 255];
        };
        const over = (fg, bg) => fg.slice(0, 3).map((v, i) => v * fg[3] + bg[i] * (1 - fg[3]));
        const bounds = colors => [
            [0, 1, 2].map(i => Math.min(...colors.map(color => color[i]))),
            [0, 1, 2].map(i => Math.max(...colors.map(color => color[i]))),
        ];
        const backgroundLayers = image => {
            const layers = [];
            let start = 0, depth = 0;
            for (let i = 0; i < image.length; i++) {
                if (image[i] === '(') depth++;
                if (image[i] === ')') depth--;
                if (image[i] === ',' && depth === 0) { layers.push(image.slice(start, i)); start = i + 1; }
            }
            layers.push(image.slice(start));
            return layers;
        };
        const luminance = rgb => rgb.map(v => v / 255).map(v => v <= .04045 ? v / 12.92 : ((v + .055) / 1.055) ** 2.4)
            .reduce((sum, v, i) => sum + v * [.2126, .7152, .0722][i], 0);
        return elements.map(el => {
            const ancestors = [];
            for (let node = el; node; node = node.parentElement) ancestors.unshift(node);
            let backgrounds = [[255, 255, 255]];
            for (const node of ancestors) {
                const nodeStyle = getComputedStyle(node);
                backgrounds = backgrounds.map(bg => over(rgba(nodeStyle.backgroundColor), bg));
                // Gradient skins use a transparent background-color. Bound all
                // computed colour stops instead of mistaking their painted dark
                // surfaces for the white canvas below. Channel bounds are
                // conservative across interpolation and layered transparency.
                for (const layer of backgroundLayers(nodeStyle.backgroundImage).reverse()) {
                    if (!/gradient\(/.test(layer)) continue;
                    const stops = [...layer.matchAll(/(?:rgba?|color|oklch|oklab|lab|lch)\([^()]*\)/g)].map(match => rgba(match[0]));
                    if (!stops.length) throw new Error(`Unsupported gradient colour: ${layer}`);
                    const [low, high] = bounds(stops);
                    const alphas = [Math.min(...stops.map(color => color[3])), Math.max(...stops.map(color => color[3]))];
                    backgrounds = bounds(backgrounds.flatMap(bg => [low, high].flatMap(color => alphas.map(alpha => over([...color, alpha], bg)))));
                }
            }
            const style = getComputedStyle(el);
            const samples = backgrounds.map(bg => {
                const fg = over(rgba(style.color), bg);
                const a = luminance(fg), b = luminance(bg);
                return { text: el.textContent?.slice(0, 45), foreground: fg, background: bg,
                    ratio: (Math.max(a, b) + .05) / (Math.min(a, b) + .05) };
            });
            // A foreground luminance inside the possible background interval
            // has an unreadable crossing even if both endpoints look readable.
            const differences = samples.map(sample => luminance(sample.foreground) - luminance(sample.background));
            if (Math.min(...differences) <= 0 && Math.max(...differences) >= 0) {
                return { ...samples[0], ratio: 1 };
            }
            return samples.reduce((worst, sample) => sample.ratio < worst.ratio ? sample : worst);
        });
    });
}

async function readable(page, selector, threshold = 4.5) {
    const colors = await readColors(page.locator(selector));
    assert.ok(colors.length, `Missing contrast target: ${selector}`);
    for (const color of colors) {
        assert.ok(color.ratio >= threshold - .01,
            `${selector}: ${color.ratio.toFixed(2)} < ${threshold}: ${JSON.stringify(color)}`);
        assertions += 1;
    }
}

async function sameCodeColors(page, inside, outside) {
    const selectors = ['.code-block', '.code-block > div:first-child > span:first-child', '.code-block button', '.code-block pre'];
    for (const suffix of selectors) {
        const a = await readColors(page.locator(`${inside} ${suffix}`));
        const b = await readColors(page.locator(`${outside} ${suffix}`));
        assert.deepEqual(a.map(({ foreground, background }) => ({ foreground, background })),
            b.map(({ foreground, background }) => ({ foreground, background })), `${inside}: ${suffix} inherits bubble colors`);
        assertions += 1;
    }
}

try {
    for (const width of [1440, 390]) {
        const context = await browser.newContext({ viewport: { width, height: 900 }, reducedMotion: 'reduce', serviceWorkers: 'block' });
        const page = await context.newPage();
        const errors = [];
        const businessRequests = [];
        page.on('pageerror', error => errors.push(error.message));
        await page.route('**/*', route => {
            if (/\/api\/|\/ws\//.test(route.request().url())) businessRequests.push(route.request().url());
            return route.abort();
        });
        // Match index.html's standards mode: quirks mode gives tables a different
        // colour-inheritance path and can retain the preceding theme's text colour.
        await page.setContent(`<!DOCTYPE html><html><head><style>${css}</style></head><body><div id="root"></div></body></html>`);
        assert.equal(await page.evaluate(() => document.compatMode), 'CSS1Compat');
        await page.addScriptTag({ content: bundle.outputFiles[0].text });
        for (const [mode, rich] of [
            ['ink-havoc', true], ['ink-havoc', false], ['ink-havoc-night', true], ['ink-havoc-night', false],
            ['light', false], ['dark', false], ['glass', false], ['spaceship', false],
            ['jelly', true], ['jelly', false], ['spider', false], ['galaxy', false],
        ]) {
            const label = `${mode}-${rich ? 'rich' : 'calm'}-${width}`;
            try {
                await page.evaluate(([mode, rich]) => window.configureTheme(mode, rich), [mode, rich]);
                await expect(page.locator('main')).toHaveAttribute('data-theme', mode);
                await expect(page.locator('main')).toHaveAttribute('data-rich', String(rich));
                await expect(page.locator('#long button', { hasText: 'Enable highlighting' })).toBeVisible();
                await expect(page.locator('#diagram [role="region"] svg')).toBeVisible();
                await expect(page.locator('#error')).toContainText('Mermaid 渲染失败');
                await expect(page.locator('#loading')).toContainText('Mermaid 图表加载中');
                if (mode.startsWith('ink-') || ['jelly', 'spider', 'galaxy'].includes(mode)) {
                    await sameCodeColors(page, '#short', '#standalone-short');
                    await sameCodeColors(page, '#long', '#standalone-long');
                    for (const selector of ['#prose .text-block > p', '#prose a', '#prose code', '#table th', '#table td',
                        '#table a', '#table code', '#short .token', '#short .react-syntax-highlighter-line-number',
                        '#long pre', '.code-block > div:first-child > span:first-child', '#long .code-block button']) {
                        await readable(page, selector);
                    }
                    await readable(page, '.code-block button[aria-label="Copy code"]', 3);
                    await readable(page, '#loading .mermaid-loading-label, #error .mermaid-error-heading, #error .mermaid-error-source');
                    await readable(page, '#diagram .mermaid-export-button', 3);
                    for (const selector of ['#table a', '#long button:has-text("Enable highlighting")']) {
                        await page.locator(selector).first().hover();
                        await readable(page, selector);
                    }
                    for (const selector of ['#long button[aria-label="Copy code"]', '#diagram .mermaid-export-button']) {
                        await page.locator(selector).first().hover();
                        await readable(page, selector, 3);
                    }
                    if (rich && mode.startsWith('ink-')) {
                        for (const selector of ['#prose blockquote', '#prose h3', '#prose .message-timestamp',
                            '#mixed .message-copy-all', '#disclosure .user-message-disclosure > span', '#diagram .markdown-embed', '#loading .markdown-embed']) {
                            await readable(page, selector);
                        }
                        await readable(page, '#prose .markdown-task-marker', 3);
                        for (const selector of ['#prose a', '#mixed .message-copy-all', '#disclosure .user-message-disclosure']) {
                            await page.locator(selector).first().hover();
                            await readable(page, selector);
                        }
                        await page.locator('#prose .message-action-button').hover();
                        await readable(page, '#prose .message-action-button', 3);
                        // The embedding surface, rather than the bubble, must be opaque in every Mermaid state.
                        for (const id of ['diagram', 'loading', 'error']) {
                            const background = await page.locator(`#${id} .markdown-embed`).evaluate(el => getComputedStyle(el).backgroundColor);
                            assert.ok(!background.includes('rgba'), `${id} embedded background is not opaque: ${background}`);
                        }
                    }
                }
                // Real settings and developer message-density controls retain
                // usable contrast and focus after the Tailwind 4 migration.
                const keyInput = page.getByLabel('示例 Provider API 密钥', { exact: true });
                await expect(keyInput).toBeVisible();
                await readable(page, '#settings label, #settings [aria-live]');
                await keyInput.fill('fixture-only-edited');
                await readable(page, '#settings input, #settings button:not(:disabled)');
                const focused = await keyInput.evaluate(element => {
                    element.focus();
                    const style = getComputedStyle(element);
                    return style.outlineStyle !== 'none' || style.boxShadow !== 'none';
                });
                assert.ok(focused, `${label}: API key field lost its focus indicator`);
                assertions += 1;
                await page.getByRole('button', { name: '撤销 示例 Provider API 密钥更改' }).click();
                for (const name of ['精简', '标准', '完整过程']) {
                    const option = page.getByRole('tab', { name, exact: true });
                    await option.click();
                    await expect(option).toHaveAttribute('aria-selected', 'true');
                    await readable(page, '#density [role=tab][aria-selected=true]', 3);
                }
                await page.locator('#long button', { hasText: 'Enable highlighting' }).click();
                await expect(page.locator('#long .react-syntax-highlighter-line-number')).toHaveCount(100);
                if (mode.startsWith('ink-') || ['jelly', 'spider', 'galaxy'].includes(mode)) await readable(page, '#long .token, #long .react-syntax-highlighter-line-number');
                await page.locator('#long button[aria-label="Copy code"]').click();
                assert.ok((await page.evaluate(() => window.copiedText)).startsWith('// A readable explanation'));
                if (mode.startsWith('ink-') || ['jelly', 'spider', 'galaxy'].includes(mode)) await readable(page, '#long .lucide-check', 3);
                await page.locator('#diagram button[title="复制 SVG"]').click();
                assert.ok((await page.evaluate(() => window.copiedText)).includes('<svg'));
                const download = page.waitForEvent('download');
                await page.locator('#diagram button[title="下载 PNG"]').click();
                assert.equal((await download).suggestedFilename(), 'mermaid-diagram.png');
                await page.locator('#mixed [data-testid="message-copy-all-button"]').click();
                assert.ok((await page.evaluate(() => window.copiedText)).includes('图文消息'));
                await page.locator('#mixed [aria-label="Zoom image"]').click();
                await expect(page.locator('[aria-label="Close zoom"]')).toBeVisible();
                const overlay = page.locator('[aria-label="Close zoom"]').locator('..').locator('..');
                const box = await overlay.boundingBox();
                assert.ok(box && box.x === 0 && box.y === 0 && box.width === width && box.height === 900,
                    `${label}: image preview does not fill the viewport`);
                if (mode.startsWith('ink-') || ['jelly', 'spider', 'galaxy'].includes(mode)) {
                    await readable(page, '[aria-label="Close zoom"], [aria-label="Copy image"]', 3);
                }
                const previousCopies = await page.evaluate(() => window.copiedImages);
                await page.locator('[aria-label="Copy image"]').click();
                await expect.poll(() => page.evaluate(() => window.copiedImages)).toBe(previousCopies + 1);
                await page.locator('[aria-label="Close zoom"]').click();
                await page.locator('#disclosure button[aria-expanded]').click();
                await expect(page.locator('#disclosure .text-block')).toBeVisible();
                await page.locator('#disclosure button[aria-expanded]').click();
                assert.deepEqual(errors, [], 'Unexpected browser exceptions');
                assert.deepEqual(businessRequests, [], 'Fixture attempted to contact a business service');
                console.log(`PASS ${label}`);
            } catch (error) {
                await page.screenshot({ path: path.join(artifacts, `${label}.png`), fullPage: true });
                throw new Error(`${label}: ${error.message}\nScreenshot directory: ${artifacts}`, { cause: error });
            }
        }
        await context.close();
    }
    console.log(`Theme regression passed: 24 scenarios, ${assertions} color/isolation assertions; no business requests.`);
} finally {
    try { await browser.close(); } finally { esbuild.stop(); }
}
