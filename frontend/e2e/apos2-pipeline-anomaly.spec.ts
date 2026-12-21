import { test, expect, type Page } from '@playwright/test';
import {
  injectSwarmData,
  injectFeatureFlags,
  toggleDetailsPanel,
  clearAllStoreData,
} from './helpers/apos2-helpers';
import {
  createSwarmState,
  createWorkerState,
  createPhase2Flags,
} from './helpers/apos2-data-factory';

// The fixture owns HTTP + WS. No request may reach a running user's backend.
test.beforeEach(async ({ page }) => {
  await page.route(url => url.pathname.startsWith('/api/'), route => {
    const path = new URL(route.request().url()).pathname;
    return route.fulfill({ json: path === '/api/sessions' ? { sessions: [], hasMore: false }
      : path === '/api/skills' ? [] : {} });
  });
  await page.routeWebSocket(/\/ws(?:\?|$)/, () => {});
  await page.goto('/');
  await expect(page.getByRole('combobox', { name: '侧栏面板' })).toBeVisible();
});

async function navigateToAPOSTab(page: Page) {
  await page.getByRole('combobox', { name: '侧栏面板' }).selectOption('apos');
  await expect(page.locator('summary').filter({ hasText: 'Agent Pipeline' })).toBeVisible();
}

async function takeTestScreenshot(page: Page, id: string, step: string) {
  await test.info().attach(`${id}-${step}`, { body: await page.screenshot(), contentType: 'image/png' });
}

// E2E 运行时 Vite 会正确解析模块路径，standalone tsc 类型兼容性由此辅助函数解决
const flags = (f: ReturnType<typeof createPhase2Flags>) => f as unknown as Record<string, boolean>;
const swarms = (s: ReturnType<typeof createSwarmState>) => ({
  swarms: s.swarms as unknown as Array<{ swarmId: string; [key: string]: unknown }>,
  activeSwarmId: s.activeSwarmId,
  panelVisible: s.panelVisible,
});

// ══════════════════════════════════════════════════════════════
// A. AgentPipelineView (TC-APOS2-007 ~ 011)
// ══════════════════════════════════════════════════════════════

test.describe('APOS Phase 2 - Agent Pipeline (TC-APOS2-007~011)', () => {
  test.beforeEach(async ({ page }) => {
    await injectFeatureFlags(page, flags(createPhase2Flags({ APOS_AGENT_PIPELINE: true })));
    await navigateToAPOSTab(page);
  });

  test('TC-APOS2-007: AgentPipelineView 空状态展示', async ({ page }) => {
    // 确保无活跃 Swarm
    await clearAllStoreData(page);
    await injectFeatureFlags(page, flags(createPhase2Flags({ APOS_AGENT_PIPELINE: true })));
    await navigateToAPOSTab(page);

    // 展开 Agent Pipeline 折叠区域
    await toggleDetailsPanel(page, 'Agent Pipeline');

    // 验证空状态标题
    const title = page.locator('h2').filter({ hasText: 'Agent Pipeline' });
    await expect(title).toBeVisible({ timeout: 5000 });

    // 验证空状态图标和文案
    const emptyIcon = page.locator('text=🔗');
    await expect(emptyIcon).toBeVisible({ timeout: 3000 });

    const noSwarmText = page.locator('text=No active Swarm');
    await expect(noSwarmText).toBeVisible({ timeout: 3000 });

    const hintText = page.locator('text=Pipeline will appear when a Swarm is running');
    await expect(hintText).toBeVisible({ timeout: 3000 });

    await takeTestScreenshot(page, 'TC-APOS2-007', '01-empty-state');
  });

  test('TC-APOS2-008: Worker 节点网格布局展示', async ({ page }) => {
    // 注入包含 4 个 Workers 的 Swarm
    const swarmState = createSwarmState(4, { phase: 'RUNNING', swarmId: 'swarm-test-008' });
    await injectSwarmData(page, swarms(swarmState));

    // 展开 Agent Pipeline
    await toggleDetailsPanel(page, 'Agent Pipeline');

    // 验证标题
    const title = page.locator('h2').filter({ hasText: 'Agent Pipeline' });
    await expect(title).toBeVisible({ timeout: 5000 });

    // 验证网格布局容器存在（grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3）
    const gridContainer = page.locator('details .grid.grid-cols-1');
    await expect(gridContainer).toBeVisible({ timeout: 5000 });

    // 验证有 4 个 Worker 节点卡片（rounded-lg border-2）
    const workerCards = page.locator('details .grid > .border-2');
    await expect(workerCards).toHaveCount(4, { timeout: 5000 });

    // 验证每个节点显示 workerId
    await expect(page.locator('text=worker-001')).toBeVisible({ timeout: 3000 });
    await expect(page.locator('text=worker-002')).toBeVisible({ timeout: 3000 });
    await expect(page.locator('text=worker-003')).toBeVisible({ timeout: 3000 });
    await expect(page.locator('text=worker-004')).toBeVisible({ timeout: 3000 });

    await takeTestScreenshot(page, 'TC-APOS2-008', '01-worker-grid');
  });

  test('TC-APOS2-009: Worker 四种状态图标（STARTING/WORKING/IDLE/TERMINATED）', async ({ page }) => {
    // 创建含 4 种状态的 Swarm（statusCycle: WORKING/STARTING/IDLE/TERMINATED）
    const swarmState = createSwarmState(4, { phase: 'RUNNING', swarmId: 'swarm-test-009' });
    await injectSwarmData(page, swarms(swarmState));

    await toggleDetailsPanel(page, 'Agent Pipeline');

    const cards = page.locator('details .grid > .border-2');
    for (const [worker, status, icon] of [
      ['worker-001', 'WORKING', '🔄'], ['worker-002', 'STARTING', '⏳'],
      ['worker-003', 'IDLE', '⏸'], ['worker-004', 'TERMINATED (error)', '❌'],
    ]) {
      await expect(cards.filter({ hasText: worker }).getByTitle(status, { exact: true })).toHaveText(icon);
    }

    await takeTestScreenshot(page, 'TC-APOS2-009', '01-status-icons');
  });

  test('TC-APOS2-010: PipelineNode 进度条显示', async ({ page }) => {
    // 注入有 WORKING 状态 Worker 的 Swarm（带 progressPercent）
    const swarmState = createSwarmState(2, { phase: 'RUNNING', swarmId: 'swarm-test-010' });
    await injectSwarmData(page, swarms(swarmState));

    await toggleDetailsPanel(page, 'Agent Pipeline');

    // WORKING Worker 应有进度条
    const progressBar = page.locator('details .grid .h-2[style]');
    await expect(progressBar).toBeVisible({ timeout: 5000 });

    // 验证进度条有 width style
    const style = await progressBar.getAttribute('style');
    expect(style).toContain('width:');

    // 验证步骤文本格式 "N/M steps"
    const stepsText = page.locator('text=/\\d+\\/\\d+ steps/');
    await expect(stepsText).toBeVisible({ timeout: 3000 });

    // 验证百分比文本
    const percentText = page.locator('details .grid').getByText('20%', { exact: true });
    await expect(percentText).toBeVisible({ timeout: 3000 });

    // 验证当前步骤描述（currentStepDescription）
    const stepDesc = page.locator('text=/Processing step/');
    await expect(stepDesc).toBeVisible({ timeout: 3000 });

    await takeTestScreenshot(page, 'TC-APOS2-010', '01-progress-bar');
  });

  test('TC-APOS2-011: PipelineNode 错误消息展示', async ({ page }) => {
    // 注入有 TERMINATED(error) 状态 Worker 的 Swarm
    const workers: Record<string, ReturnType<typeof createWorkerState>> = {};
    workers['worker-err'] = createWorkerState('TERMINATED', {
      workerId: 'worker-err',
      terminationReason: 'error',
      errorMessage: 'Process terminated unexpectedly',
    });

    await injectSwarmData(page, {
      swarms: [{
        swarmId: 'swarm-test-011',
        teamName: 'test-team',
        phase: 'RUNNING',
        activeWorkers: 0,
        totalWorkers: 1,
        completedTasks: 0,
        totalTasks: 1,
        workers,
      }] as any,
      activeSwarmId: 'swarm-test-011',
      panelVisible: true,
    });

    await toggleDetailsPanel(page, 'Agent Pipeline');

    // 验证错误消息显示 ⚠️ + errorMessage
    const errorMsg = page.locator('text=⚠️ Process terminated unexpectedly');
    await expect(errorMsg).toBeVisible({ timeout: 5000 });

    // 验证边框为红色
    const errorCard = page.locator('details .grid > .border-err');
    await expect(errorCard).toBeVisible({ timeout: 3000 });

    // 验证 ❌ 图标
    await expect(errorCard.locator('text=❌')).toBeVisible({ timeout: 3000 });

    // 验证 Swarm 存在但 Workers 为空 时的等待提示
    await injectSwarmData(page, {
      swarms: [{
        swarmId: 'swarm-test-011b',
        teamName: 'test-team',
        phase: 'RUNNING',
        activeWorkers: 0,
        totalWorkers: 0,
        completedTasks: 0,
        totalTasks: 0,
        workers: {},
      }] as any,
      activeSwarmId: 'swarm-test-011b',
      panelVisible: true,
    });
    await page.waitForTimeout(400);

    const waitingText = page.locator('text=Waiting for workers to start...');
    await expect(waitingText).toBeVisible({ timeout: 5000 });

    await takeTestScreenshot(page, 'TC-APOS2-011', '01-error-message');
  });
});

// ══════════════════════════════════════════════════════════════
// B. AgentDAGChart (TC-APOS2-012 ~ 015)
// ══════════════════════════════════════════════════════════════

test.describe('APOS Phase 2 - Agent DAG Chart (TC-APOS2-012~015)', () => {
  test.beforeEach(async ({ page }) => {
    await injectFeatureFlags(page, flags(createPhase2Flags()));
    // DAG 图组件在 Sidebar 的 DAG Tab 中渲染，需先导航至该 Tab
    await page.getByRole('combobox', { name: '侧栏面板' }).selectOption('dag');
  });

  test('TC-APOS2-012: DAG 图空状态', async ({ page }) => {
    // 确保 coordinatorStore 无任务数据
    await page.evaluate(async () => {
      const mod = await import('/src/store/coordinatorStore.ts');
      const store = (mod as any).useCoordinatorStore;
      store.setState({ agentTasks: [], activeWorkflow: null, mailboxEvents: [] });
    });
    await page.waitForTimeout(300);

    // 查找 DAG 组件的空状态
    // AgentDAGChart 空状态显示 Network 图标 + "暂无 Agent 任务"
    const emptyText = page.locator('text=暂无 Agent 任务');
    await expect(emptyText).toBeVisible({ timeout: 5000 });

    const hintText = page.locator('text=当 Agent 协作任务开始时，DAG 将自动显示');
    await expect(hintText).toBeVisible({ timeout: 3000 });

    await takeTestScreenshot(page, 'TC-APOS2-012', '01-dag-empty');
  });

  test('TC-APOS2-013: 三层边策略（显式依赖/mailbox/时间推断）', async ({ page }) => {
    // 注入 coordinatorStore Agent 任务数据
    await page.evaluate(async () => {
      const mod = await import('/src/store/coordinatorStore.ts');
      const store = (mod as any).useCoordinatorStore;
      const now = Date.now();
      store.setState({
        agentTasks: [
          {
            taskId: 'task-a', agentName: 'Planner', agentType: 'coordinator',
            description: 'Plan task', status: 'running', startTime: now - 10000,
            parentTaskId: null, dependencies: [], progress: '', result: '',
          },
          {
            taskId: 'task-b', agentName: 'Coder', agentType: 'worker',
            description: 'Write code', status: 'running', startTime: now - 8000,
            parentTaskId: 'task-a', dependencies: [], progress: '', result: '',
          },
          {
            taskId: 'task-c', agentName: 'Reviewer', agentType: 'worker',
            description: 'Review code', status: 'pending', startTime: now - 3000,
            parentTaskId: null, dependencies: [], progress: '', result: '',
          },
          {
            taskId: 'task-d', agentName: 'Publisher', agentType: 'worker',
            description: 'Publish', status: 'pending', startTime: now - 500,
            parentTaskId: null, dependencies: [], progress: '', result: '',
          },
        ],
        mailboxEvents: [
          { from: 'Coder', to: 'Reviewer', messageSize: 1024, contentType: 'text/json', timestamp: now - 2000 },
        ],
        activeWorkflow: { currentPhaseIndex: 0 },
      });
    });
    await page.waitForTimeout(500);

    // 检查实际渲染的 SVG，颜色跟随主题，时间推断只能出现在没有其他连接的相邻阶段。
    const edges = page.locator('.agent-dag .react-flow__edge');
    await expect(edges).toHaveCount(3);
    const edge = (key: string) => edges.and(page.locator(`[data-id^="e-task-${key}-"]`));
    const explicit = edge('a-task-b-explicit_dependency');
    const mailbox = edge('b-task-c-mailbox_communication');
    const inferred = edge('c-task-d-time_inferred');
    await expect(mailbox).toContainText('1024B');
    for (const item of [explicit, mailbox, inferred]) {
      // A straight vertical SVG line can have zero width despite being drawn.
      const path = item.locator('.react-flow__edge-path');
      await expect(path).toHaveCSS('visibility', 'visible');
      expect(await path.evaluate(node => (node as SVGPathElement).getTotalLength())).toBeGreaterThan(0);
    }
    const colors = await edges.locator('.react-flow__edge-path').evaluateAll(
      paths => paths.map(path => getComputedStyle(path).stroke),
    );
    expect(new Set(colors).size).toBe(3);
    await expect(inferred.locator('.react-flow__edge-path')).toHaveCSS('stroke-dasharray', '5px, 5px');
  });

  test('TC-APOS2-014: 节点 >20 自动折叠', async ({ page }) => {
    // 注入 25 个 Agent 任务
    await page.evaluate(async () => {
      const mod = await import('/src/store/coordinatorStore.ts');
      const store = (mod as any).useCoordinatorStore;
      const now = Date.now();
      const tasks = Array.from({ length: 25 }, (_, i) => ({
        taskId: `task-${i}`,
        agentName: `Agent-${i}`,
        agentType: 'worker',
        description: `Task ${i}`,
        status: 'completed',
        startTime: now - (25 - i) * 3000,
        parentTaskId: i > 0 ? `task-${i - 1}` : null,
        dependencies: [],
        progress: '',
        result: '',
      }));
      store.setState({ agentTasks: tasks, activeWorkflow: { currentPhaseIndex: 0 }, mailboxEvents: [] });
    });
    await page.waitForTimeout(800);

    // 验证摘要节点存在，显示 "+5 more"
    const summaryNode = page.locator('text=+5 more');
    await expect(summaryNode).toBeVisible({ timeout: 8000 });

    // 验证摘要描述
    const summaryDesc = page.locator('text=共 25 个节点，已折叠显示');
    await expect(summaryDesc).toBeVisible({ timeout: 5000 });

    await takeTestScreenshot(page, 'TC-APOS2-014', '01-auto-collapse');
  });

  test('TC-APOS2-015: DAG 全屏模式切换', async ({ page }) => {
    // 注入 2 个 Agent 任务使 DAG 有内容
    await page.evaluate(async () => {
      const mod = await import('/src/store/coordinatorStore.ts');
      const store = (mod as any).useCoordinatorStore;
      const now = Date.now();
      store.setState({
        agentTasks: [
          { taskId: 't1', agentName: 'A1', agentType: 'worker', description: 'T1', status: 'running', startTime: now - 5000, parentTaskId: null, dependencies: [], progress: '', result: '' },
          { taskId: 't2', agentName: 'A2', agentType: 'worker', description: 'T2', status: 'running', startTime: now - 3000, parentTaskId: 't1', dependencies: [], progress: '', result: '' },
        ],
        activeWorkflow: { currentPhaseIndex: 0 },
        mailboxEvents: [],
      });
    });
    await page.waitForTimeout(500);

    // 找到全屏按钮（title="全屏"）
    const fullscreenBtn = page.locator('button[title="全屏"]');
    await expect(fullscreenBtn).toBeVisible({ timeout: 5000 });

    // Chromium headless can deny the API even with a trusted click. A
    // timeout, missing request or unrelated event must never pass this test.
    await page.evaluate(() => {
      const dag = document.querySelector<HTMLElement>('.agent-dag')!;
      dag.addEventListener('fullscreenerror', () => { dag.dataset.fullscreenResult = 'denied'; }, { once: true });
      dag.addEventListener('fullscreenchange', () => { dag.dataset.fullscreenResult = 'entered'; }, { once: true });
    });
    await fullscreenBtn.click();
    const dag = page.locator('.agent-dag');
    await expect(dag).toHaveAttribute('data-fullscreen-result', /^(entered|denied)$/);
    const exitFullscreenBtn = page.locator('button[title="退出全屏"]');
    if (await dag.getAttribute('data-fullscreen-result') === 'denied') {
      test.info().annotations.push({ type: 'browser', description: 'Fullscreen API denied. Only denial behavior checked.' });
      await expect(exitFullscreenBtn).toHaveCount(0);
    } else {
      expect(await dag.evaluate(node => node === document.fullscreenElement)).toBe(true);
      await exitFullscreenBtn.click();
    }
    await expect(fullscreenBtn).toBeVisible();
    expect(await page.evaluate(() => document.fullscreenElement === null)).toBe(true);

    await takeTestScreenshot(page, 'TC-APOS2-015', '01-fullscreen-toggle');
  });
});

// ══════════════════════════════════════════════════════════════
// C. 资源消耗追踪 (TC-APOS2-016 ~ 018)
// ══════════════════════════════════════════════════════════════

test.describe('APOS Phase 2 - Resource Consumption (TC-APOS2-016~018)', () => {
  test.beforeEach(async ({ page }) => {
    await injectFeatureFlags(page, flags(createPhase2Flags()));
    await navigateToAPOSTab(page);
  });

  test('TC-APOS2-016: 资源面板空状态', async ({ page }) => {
    // 验证 Pipeline 区域存在但无 Worker 时，不展示资源数据
    await clearAllStoreData(page);
    await injectFeatureFlags(page, flags(createPhase2Flags()));
    await navigateToAPOSTab(page);
    await toggleDetailsPanel(page, 'Agent Pipeline');

    // 空状态：无 Swarm，资源消耗数据不展示
    const noSwarmText = page.locator('text=No active Swarm');
    await expect(noSwarmText).toBeVisible({ timeout: 5000 });

    await takeTestScreenshot(page, 'TC-APOS2-016', '01-resource-empty');
  });

  test('TC-APOS2-017: 多 Worker 资源面板节点数量', async ({ page }) => {
    // 注入带有 toolCallCount 和 tokenConsumed 数据的 Swarm
    const swarmState = createSwarmState(3, { phase: 'RUNNING', swarmId: 'swarm-resource-017' });
    await injectSwarmData(page, swarms(swarmState));

    await toggleDetailsPanel(page, 'Agent Pipeline');

    // PipelineNode 组件本身不直接展示 toolCallCount，但 SwarmStore 的 logs 中记录了
    // 验证 Worker 节点卡片存在
    const workerCards = page.locator('details .grid > .border-2');
    await expect(workerCards.first()).toBeVisible({ timeout: 5000 });
    const cardCount = await workerCards.count();
    expect(cardCount).toBe(3);

    await takeTestScreenshot(page, 'TC-APOS2-017', '01-worker-resource');
  });

  test('TC-APOS2-018: 高消耗 Worker 的进度展示', async ({ page }) => {
    // 注入高消耗 Worker
    const highConsumptionWorker = createWorkerState('WORKING', {
      workerId: 'worker-heavy',
      toolCallCount: 150,
      tokenConsumed: 500000,
      progressPercent: 80,
      totalSteps: 20,
      completedSteps: 16,
      currentStepDescription: 'Heavy processing...',
    });

    await injectSwarmData(page, {
      swarms: [{
        swarmId: 'swarm-resource-018',
        teamName: 'test-team',
        phase: 'RUNNING',
        activeWorkers: 1,
        totalWorkers: 1,
        completedTasks: 0,
        totalTasks: 1,
        workers: { 'worker-heavy': highConsumptionWorker },
      }] as any,
      activeSwarmId: 'swarm-resource-018',
      panelVisible: true,
    });

    await toggleDetailsPanel(page, 'Agent Pipeline');

    // 验证 Worker 节点展示且有进度信息
    const workerCard = page.locator('details .grid > .border-2');
    await expect(workerCard).toBeVisible({ timeout: 5000 });

    // 验证进度条显示 80%
    const progressBar = page.locator('details .grid .h-2[style]');
    await expect(progressBar).toBeVisible({ timeout: 3000 });

    await expect(workerCard.getByText('80%', { exact: true })).toBeVisible();
    await takeTestScreenshot(page, 'TC-APOS2-018', '01-resource-progress');
  });
});

// ══════════════════════════════════════════════════════════════
// D. 异常检测 (TC-APOS2-019 ~ 024)
// ══════════════════════════════════════════════════════════════

type Rule = 'loop_detection' | 'stall_detection' | 'error_cascade';
const sessionId = '59d33c2b-8395-4610-884e-5c1bd996f78c';
const swarmId = 'team-apos';
const workerId = 'worker-01';
const runId = '01075bfb-eb38-4a0e-95b7-4599b92b9267';

async function publishSnapshot(page: Page, rules: Rule[], owner = sessionId) {
  // Exercise the actual v4 dispatcher. The browser receives rule IDs, never
  // command arguments or tool responses from the worker.
  await page.evaluate(async ({ owner, swarmId, workerId, runId, rules }) => {
    const { dispatch } = await import('/src/api/dispatch.ts');
    const { runtimeEnvelope } = await import('/src/test/runtimeEnvelope.ts');
    const leader = '61a2dde6-16f0-41ce-9d86-f819a2b01965';
    dispatch({
      ...runtimeEnvelope({ sessionId: owner, taskId: leader, runId: leader,
        sourceTaskId: leader, sourceRunId: leader }),
      _sessionId: owner, type: 'swarm_state_update', swarmId, phase: 'RUNNING',
      activeWorkers: 1, totalWorkers: 1, completedTasks: 0, totalTasks: 1,
      workers: { [workerId]: { workerId, status: 'WORKING', runId,
        currentTask: '核对样例', toolCallCount: 10, tokenConsumed: 20, anomalyRules: rules } },
    });
  }, { owner, swarmId, workerId, runId, rules });
}

const alerts = (page: Page) => page.locator('section').filter({
  has: page.getByRole('heading', { name: '异常告警', exact: true }),
}).last();

test.describe('APOS Phase 2 - Anomaly Detection (TC-APOS2-019~024)', () => {
  test.beforeEach(async ({ page }) => {
    await injectFeatureFlags(page, flags(createPhase2Flags()));
    await navigateToAPOSTab(page);
    await page.evaluate(async id => {
      const { useSessionStore } = await import('/src/store/sessionStore.ts');
      const { markSessionBound } = await import('/src/api/dispatch.ts');
      useSessionStore.setState({ sessionId: id });
      markSessionBound(id);
    }, sessionId);
    await page.locator('summary').filter({ hasText: 'Agent Pipeline' }).click();
    await expect(alerts(page).getByText('当前会话暂无告警')).toBeVisible();
  });

  test('TC-APOS2-019: 缺少告警或其他会话的更新都不可中止', async ({ page }) => {
    await publishSnapshot(page, []);
    await publishSnapshot(page, ['loop_detection'], 'other-session');
    await expect(alerts(page).getByText('当前会话暂无告警')).toBeVisible();
    await expect(alerts(page).getByRole('button', { name: '中止 Worker' })).toHaveCount(0);
    await publishSnapshot(page, ['loop_detection']);
    await expect(alerts(page).getByRole('button', { name: '中止 Worker' })).toBeEnabled();
    await publishSnapshot(page, []);
    await expect(alerts(page).getByText('当前会话暂无告警')).toBeVisible();
  });

  for (const [id, rule, label] of [
    ['020', 'loop_detection', '重复操作（严重）'],
    ['021', 'stall_detection', '进度停滞（严重）'],
    ['022', 'error_cascade', '连续失败（错误）'],
  ] as const) {
    test(`TC-APOS2-${id}: Worker 快照展示 ${rule}`, async ({ page }) => {
      await publishSnapshot(page, [rule]);
      await expect(alerts(page).getByText(label)).toBeVisible();
      await expect(alerts(page).getByRole('button', { name: '中止 Worker' })).toBeEnabled();
      await expect(alerts(page).getByRole('button', { name: '忽略' })).toBeEnabled();
      await page.evaluate(async () => {
        const { useSessionStore } = await import('/src/store/sessionStore.ts');
        useSessionStore.setState({ sessionId: 'other-session' });
      });
      await expect(alerts(page).getByText('当前会话暂无告警')).toBeVisible();
      await expect(alerts(page)).not.toContainText(label);
    });
  }

  test('TC-APOS2-023: 只提交一次，收到匹配回执后区分受理和完成', async ({ page }) => {
    await publishSnapshot(page, ['loop_detection']);
    const path = `/api/swarm/${swarmId}/worker/${workerId}/abort`;
    const requests: import('@playwright/test').Request[] = [];
    let release!: () => void;
    const receipt = new Promise<void>(resolve => { release = resolve; });
    await page.route('**' + path, async route => {
      requests.push(route.request());
      await receipt;
      await route.fulfill({ json: { sessionId, swarmId, workerId, runId,
        status: 'cancelling', cancelRequested: true, cleanupStatus: 'pending', auditRecorded: true } });
    });
    const panel = alerts(page);
    await panel.getByRole('button', { name: '中止 Worker' }).click();
    try {
      await expect(panel.getByRole('button', { name: /正在请求中止/ })).toBeDisabled();
      await expect(panel.getByRole('button', { name: '忽略' })).toBeDisabled();
      await expect.poll(() => requests.length).toBe(1);
      expect(requests[0].method()).toBe('POST');
      expect(requests[0].headers()['x-session-id']).toBe(sessionId);
      expect(requests[0].postDataJSON()).toEqual({
        sessionId, runId, triggeredBy: 'anomaly_alert', reason: 'user_abort',
      });
    } finally {
      release();
    }
    await expect(panel.getByRole('status')).toContainText('已受理中止请求');
    await expect(panel.getByText('当前会话暂无告警')).toBeVisible();
    await expect(panel.getByRole('button', { name: '中止 Worker' })).toHaveCount(0);
    const resolved = await page.evaluate(async () => {
      const { useAnomalyStore } = await import('/src/store/anomalyStore.ts');
      return useAnomalyStore.getState().resolvedHistory;
    });
    expect(resolved).toMatchObject([{ sessionId, swarmId, workerId, runId, resolution: 'abort' }]);
    expect(requests).toHaveLength(1);
  });

  test('TC-APOS2-024: 忽略后 30 秒内不重复提醒，超期可再次提醒', async ({ page }) => {
    const now = Date.now();
    await page.clock.setFixedTime(now);
    let posts = 0;
    page.on('request', request => { if (request.url().endsWith('/abort')) posts++; });
    await publishSnapshot(page, ['loop_detection']);
    const panel = alerts(page);
    await panel.getByRole('button', { name: '忽略' }).click();
    await expect(panel.getByText('当前会话暂无告警')).toBeVisible();
    await page.clock.setFixedTime(now + 29_999);
    await publishSnapshot(page, ['loop_detection']);
    await expect(panel.getByText('当前会话暂无告警')).toBeVisible();
    await page.clock.setFixedTime(now + 30_001);
    await publishSnapshot(page, ['loop_detection']);
    await expect(panel.getByRole('button', { name: '中止 Worker' })).toBeEnabled();
    expect(posts).toBe(0);
  });
});
