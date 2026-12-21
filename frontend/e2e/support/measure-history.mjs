// Run from frontend after building zk-server and the static site. No model calls.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdir, mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { chromium } from '@playwright/test';

const repo = fileURLToPath(new URL('../../../', import.meta.url));
const binary = resolve(process.env.ZK_E2E_SERVER_BINARY ?? join(repo, 'target/release/zk-server'));
const site = resolve(process.argv[2] ?? join(repo, 'frontend/dist'));
const host = '127.0.0.1';
const socket = createServer().listen(0, host);
await once(socket, 'listening');
const port = socket.address().port;
socket.close();
await once(socket, 'close');
const origin = `http://${host}:${port}`;
const home = await mkdtemp(join(tmpdir(), 'zk-history-'));
const workspace = join(home, 'workspace');
const database = join(home, 'runtime.sqlite3');
const model = 'dashscope/qwen4-max';

// Seed only the disposable server's newly created persistent session.
function seed(id, count) {
    const db = new DatabaseSync(database);
    try {
        assert.equal(db.prepare('SELECT content_retention FROM sessions WHERE id=?').get(id).content_retention, 'persistent');
        db.function('zk_ephemeral_ref_valid', (_id, _content) => 0);
        db.exec('BEGIN');
        const insert = db.prepare(`INSERT INTO messages(id,session_id,role,content_json,created_at,seq_num)
            VALUES(?,?,?,?,'2026-01-01T00:00:00.000Z',?)`);
        for (let n = 1; n <= count; n++) {
            const text = `zk-history-${n} ${'text '.repeat(99)}`;
            insert.run(`${id}-${n}`, id, n % 2 ? 'user' : 'assistant', JSON.stringify([{ type: 'text', text }]), n);
        }
        db.exec('COMMIT');
    } finally {
        db.close();
    }
}

async function measure(browser, rounds) {
    const response = await fetch(origin + '/api/sessions', {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ model }),
    });
    assert.equal(response.status, 201);
    const { sessionId } = await response.json();
    const count = rounds * 2;
    seed(sessionId, count);
    const page = await browser.newPage();
    await page.addInitScript(id => sessionStorage.setItem('zkcode.activeSessionId', id), sessionId);
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    let snapshot;
    page.on('websocket', ws => ws.on('framereceived', ({ payload }) => {
        const received = performance.now();
        const frame = JSON.parse(String(payload));
        if (frame.type === 'session_restored') {
            snapshot = { received, bytes: Buffer.byteLength(payload), messages: frame.messages };
        }
    }));
    for (const visit of ['open', 'reload']) {
        snapshot = null;
        const start = performance.now();
        if (visit === 'open') await page.goto(origin, { waitUntil: 'domcontentloaded' });
        else await page.reload({ waitUntil: 'domcontentloaded' });
        await page.getByText(`zk-history-${count} `).first().waitFor({ state: 'visible', timeout: 15000 });
        const renderMs = Math.round(performance.now() - start);
        assert.deepEqual(errors, []);
        assert.equal(snapshot.messages.length, count);
        snapshot.messages.forEach((message, index) => assert.equal(message.uuid, `${sessionId}-${index + 1}`));
        console.log(JSON.stringify({ rounds, visit, bytes: snapshot.bytes,
            restoreMs: Math.round(snapshot.received - start), renderMs }));
    }
    await page.close();
}

let browser, child, closed;
try {
    await mkdir(workspace);
    child = spawn(binary, [], {
        cwd: workspace, stdio: ['ignore', 'ignore', 'inherit'],
        env: {
            HOME: home, PATH: process.env.PATH, ZK_HOST: host, ZK_PORT: String(port),
            ZK_DB_PATH: database, ZK_STATIC_DIR: site, ZK_LOG: 'warn', ZK_LOG_FILE: join(home, 'test.log'),
            ZK_WORKSPACE_DEFAULT_ROOT: workspace, ZK_WORKSPACE_ALLOWED_ROOTS: workspace,
            ZK_CORS_ALLOWED_ORIGINS: origin, ZK_SNAPSHOT_DIR: join(home, 'snapshots'),
            ZK_SCRATCHPAD_SYSTEM_ROOT: join(home, 'scratchpad'), MCP_REGISTRY_PATH: join(home, 'mcp.json'),
            ZK_DEFAULT_MODEL: model, ZK_LLM_API_KEY: 'local-fixture', ZK_LLM_BASE_URL: 'http://127.0.0.1:1/v1',
            ZK_DEMO_CREDENTIAL_DB: join(repo, 'configuration/bootstrap/demo-credentials.db'),
            ZK_DEV_ALLOW_DEMO_CREDENTIAL: '0', ZK_PYTHON_ENABLED: 'false', ZK_PYTHON_UDS: join(home, 'disabled.sock'),
            ZK_AGENT_ENABLED: 'false', ZK_CRON_ENABLED: 'false',
        },
    });
    await once(child, 'spawn');
    closed = once(child, 'close');
    for (let attempt = 0; ; attempt++) {
        assert.equal(child.exitCode, null, 'fixture server exited');
        assert.ok(attempt < 80, 'fixture server never became ready');
        const health = await fetch(origin + '/api/health/live', { signal: AbortSignal.timeout(1000) }).catch(() => null);
        if (health?.ok) break;
        await sleep(250);
    }
    browser = await chromium.launch({ channel: 'chrome' });
    for (const rounds of [100, 200, 443, 5000]) await measure(browser, rounds);
} finally {
    if (closed) {
        child.kill('SIGTERM');
        await closed;
    }
    await browser?.close();
    await rm(home, { recursive: true, force: true });
}
