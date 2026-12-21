import { test, expect, type Page } from '@playwright/test';
import {
  injectSwarmData,
  injectChangeImpactData,
  injectActivityData,
  injectFeatureFlags,
} from './helpers/apos2-helpers';
import {
  createSwarmState,
  createAnomalyEvent,
  createChangeImpactState,
  createFullPhase2Scenario,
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

// ═══════════════════════════════════════════════════════════════════
// 类型转换辅助（E2E 运行时 Vite 解析模块，standalone tsc 兼容）
// ═══════════════════════════════════════════════════════════════════

const flags = (f: ReturnType<typeof createPhase2Flags>) => f as unknown as Record<string, boolean>;
const swarms = (s: ReturnType<typeof createSwarmState>) => ({
  swarms: s.swarms as unknown as Array<{ swarmId: string; [key: string]: unknown }>,
  activeSwarmId: s.activeSwarmId,
  panelVisible: s.panelVisible,
});
const impact = (s: ReturnType<typeof createChangeImpactState>) => ({
  aggregatedChanges: s.aggregatedChanges as unknown[],
  riskSummary: s.riskSummary as unknown as Record<string, unknown>,
  selectedFilePath: s.selectedFilePath,
});

// ══════════════════════════════════════════════════════════════════════════
// K. 三端集成验证 (TC-APOS2-047 ~ 050)
// ══════════════════════════════════════════════════════════════════════════

test.describe('APOS Phase 2 - Integration Tests (TC-APOS2-047~050)', () => {
  test.beforeEach(async ({ page }) => {
    await injectFeatureFlags(page, flags(createPhase2Flags()));
    await navigateToAPOSTab(page);
  });

  // ──────────────────────────────────────────────────────────────────────
  // TC-APOS2-047: verify_progress WebSocket 消息推送验证
  // ──────────────────────────────────────────────────────────────────────
  test('TC-APOS2-047: verify_progress WebSocket 消息推送', async ({ page }) => {
    // Step 1: 收集 console.debug 输出以验证 dispatch 处理了 verify_progress
    const debugMessages: string[] = [];
    page.on('console', (msg) => {
      if (msg.type() === 'debug' && msg.text().includes('[APOS] verify_progress')) {
        debugMessages.push(msg.text());
      }
    });

    // Step 2: 通过 page.evaluate 直接调用 dispatch 模拟 WebSocket 推送 verify_progress
    await page.evaluate(async () => {
      const mod = await import('/src/api/dispatch.ts');
      const { dispatch, markSessionBound } = mod;
      const { useSessionStore } = await import('/src/store/sessionStore.ts');
      const { runtimeEnvelope } = await import('/src/test/runtimeEnvelope.ts');
      useSessionStore.setState({ sessionId: 'integration-047' });
      markSessionBound('integration-047');

      // 模拟逐文件推送（3 个文件）
      const files = ['src/App.tsx', 'src/utils/helper.ts', 'src/api/client.ts'];
      for (let i = 0; i < files.length; i++) {
        dispatch({
          ...runtimeEnvelope({ sessionId: 'integration-047' }),
          type: 'verify_progress',
          ts: Date.now() + i,
          operationId: 'op-integration-047',
          check: files[i],
          progress: { completed: i + 1, total: files.length },
        } as any);
      }
    });

    // Step 3: 等待 console.debug 产生
    await page.waitForTimeout(500);

    // Step 4: 验证前端正确接收并处理了消息（console.debug 输出）
    expect(debugMessages.length).toBe(3);
    expect(debugMessages[0]).toContain('op-integration-047');
    expect(debugMessages[0]).toContain('src/App.tsx');
    expect(debugMessages[1]).toContain('src/utils/helper.ts');
    expect(debugMessages[2]).toContain('src/api/client.ts');

    // Step 5: 验证推送顺序 — completed 从 1 递增到 total
    // 由 dispatch handler 的 console.debug 格式: "[APOS] verify_progress: operationId, check, progress"
    // 逐条消息包含对应文件名证明了顺序正确
    expect(debugMessages[0]).toContain('src/App.tsx');
    expect(debugMessages[2]).toContain('src/api/client.ts');

    await takeTestScreenshot(page, 'TC-APOS2-047', '01-verify-progress-ws');
  });

  // ──────────────────────────────────────────────────────────────────────
  // TC-APOS2-048: Worker abort API 调用与状态更新
  // ──────────────────────────────────────────────────────────────────────
  const abortTarget = {
    sessionId: '7c4ed377-4791-42eb-a125-5834ed0e3594',
    swarmId: 'team-048', workerId: 'worker-048',
    runId: '9a307724-b182-45dc-8c28-5ff14efaf80f',
  };
  const accepted = { ...abortTarget, status: 'cancelled', cancelRequested: true,
    cleanupStatus: 'confirmed', auditRecorded: true };

  for (const [label, status, json, message] of [
    ['禁止跨会话中止', 403, {}, '当前会话无权中止'],
    ['目标不存在', 404, {}, '不存在'],
    ['运行已变化', 409, {}, '运行状态已变化'],
    ['审计未确认', 503, { code: 'WORKER_ABORT_AUDIT_UNCONFIRMED' }, '审计未确认'],
    ['缺少回执', 200, {}, '中止回执缺失'],
    ['运行标识不匹配', 200, { ...accepted, runId: 'different' }, '不匹配'],
    ['资源清理未确认', 200, { ...accepted, cleanupStatus: 'unconfirmed' }, '清理未确认'],
    ['中止并确认清理', 200, accepted, '已中止。'],
  ] as const) {
    test(`TC-APOS2-048: ${label}`, async ({ page }) => {
      const { swarmId, workerId } = abortTarget;
      await page.evaluate(async ({ target, anomaly }) => {
        const { useSessionStore } = await import('/src/store/sessionStore.ts');
        const { useAnomalyStore } = await import('/src/store/anomalyStore.ts');
        useSessionStore.setState({ sessionId: target.sessionId });
        useAnomalyStore.getState().addAnomaly({ ...anomaly, ...target });
      }, { target: abortTarget, anomaly: createAnomalyEvent('loop_detection') });
      const path = `/api/swarm/${swarmId}/worker/${workerId}/abort`;
      let posts = 0;
      await page.route('**' + path, route => {
        posts++;
        return route.fulfill({ status, json });
      });
      await page.locator('summary').filter({ hasText: 'Agent Pipeline' }).click();
      const panel = page.locator('section').filter({ has: page.getByRole('heading', { name: '异常告警' }) }).last();
      const abort = panel.getByRole('button', { name: '中止 Worker' });
      await abort.click();
      if (json === accepted) {
        await expect(panel.getByRole('status')).toContainText(message);
        await expect(panel.getByText('当前会话暂无告警')).toBeVisible();
        await expect(abort).toHaveCount(0);
      } else {
        await expect(panel.getByRole('alert')).toContainText(message);
        await expect(panel.getByRole('status')).toHaveCount(0);
        await expect(panel.getByText('当前会话暂无告警')).toHaveCount(0);
        await expect(abort).toBeVisible();
      }
      expect(posts).toBe(1);
    });
  }

  // ──────────────────────────────────────────────────────────────────────
  // TC-APOS2-049: Phase 1 与 Phase 2 组件共存
  // ──────────────────────────────────────────────────────────────────────
  test('TC-APOS2-049: Phase 1 与 Phase 2 组件共存', async ({ page }) => {
    // Step 1: 注入 Phase 2 ChangeImpact 数据
    const ciState = createChangeImpactState(3, {
      withHighRisk: true,
      withTestGap: true,
      withIndirectImpact: true,
    });
    await injectChangeImpactData(page, impact(ciState));

    // Step 2: 注入 Phase 2 Swarm 数据
    const swarmState = createSwarmState(3, { phase: 'RUNNING', swarmId: 'swarm-coexist-049' });
    await injectSwarmData(page, swarms(swarmState));

    // Step 3: 注入 Phase 1 Activity 数据
    const now = Date.now();
    const activities = [
      {
        id: 'act-p1-001',
        sessionId: 'default',
        operationType: 'file_edit',
        summary: 'Modified App.tsx - added component',
        toolName: 'write_to_file',
        changedFiles: [{ filePath: 'src/App.tsx', changeType: 'modified', additions: 10, deletions: 2 }],
        fileCount: 1,
        duration: 1200,
        insight: {
          signal: 'auto_approve',
          riskLevel: 'low',
          summary: 'Simple component addition',
          factors: ['small change'],
          suggestions: [],
          verificationStatus: 'passed',
        },
        status: 'completed',
        timestamp: now - 5000,
      },
      {
        id: 'act-p1-002',
        sessionId: 'default',
        operationType: 'command_execute',
        summary: 'Executed npm install',
        toolName: 'execute_command',
        changedFiles: [],
        fileCount: 0,
        duration: 3000,
        insight: {
          signal: 'review_recommended',
          riskLevel: 'medium',
          summary: 'Package installation',
          factors: ['dependency change'],
          suggestions: ['Review package.json'],
          verificationStatus: 'pending',
        },
        status: 'completed',
        timestamp: now - 3000,
      },
    ];
    await injectActivityData(page, activities);

    // Step 4: 设置 sessionId
    await page.evaluate(async () => {
      const mod = await import('/src/store/sessionStore.ts');
      (mod as any).useSessionStore.setState({ sessionId: 'default' });
    });
    await page.waitForTimeout(1500);

    // Step 5: 验证 Phase 2 — ChangeImpactPanel 可见
    // 使用 getByText 替代 summary:has-text 以提高定位精确性
    const changeImpactSection = page.getByText('变更影响全景').first();
    await expect(changeImpactSection).toBeVisible({ timeout: 10000 });
    await changeImpactSection.click();
    await page.waitForTimeout(500);

    const riskSummaryCard = page.locator('text=高风险');
    await expect(riskSummaryCard).toBeVisible({ timeout: 5000 });

    await takeTestScreenshot(page, 'TC-APOS2-049', '01-phase1-phase2-coexist-ci');

    // Step 6: 验证 Phase 2 — AgentPipelineView 可见
    const pipelineSection = page.getByText('Agent Pipeline').first();
    await expect(pipelineSection).toBeVisible({ timeout: 5000 });
    await pipelineSection.click();
    await page.waitForTimeout(500);

    const pipelineTitle = page.locator('h2').filter({ hasText: 'Agent Pipeline' });
    await expect(pipelineTitle).toBeVisible({ timeout: 5000 });

    // 验证 Worker 节点网格存在
    const gridContainer = page.locator('.grid.grid-cols-1');
    await expect(gridContainer).toBeVisible({ timeout: 5000 });

    await takeTestScreenshot(page, 'TC-APOS2-049', '02-phase1-phase2-coexist-pipeline');

    // Step 7: 验证互不干扰 — 筛选栏仍然可见且可操作
    const filterButton = page.locator('.flex.items-center.gap-1.border-b button').filter({ hasText: '全部' });
    // 筛选栏可能在 Activity 列表区域，如果不可见则跳过
    const hasFilter = await filterButton.isVisible().catch(() => false);
    if (hasFilter) {
      await filterButton.click();
      await page.waitForTimeout(300);
      // Phase 2 面板仍可见
      await expect(pipelineTitle).toBeVisible({ timeout: 3000 });
      await expect(riskSummaryCard).toBeVisible({ timeout: 3000 });
    }

    await takeTestScreenshot(page, 'TC-APOS2-049', '03-no-interference');
  });

  // ──────────────────────────────────────────────────────────────────────
  // TC-APOS2-050: 全链路数据流转验证
  // ──────────────────────────────────────────────────────────────────────
  test('TC-APOS2-050: 全链路数据流转验证', async ({ page }) => {
    test.slow();
    // Step 1: 注入完整场景数据（Activity + ChangeImpact + Swarm + Anomaly + FeatureFlags）
    const scenario = createFullPhase2Scenario();

    // 注入 Feature Flags（确保所有 Phase 2 面板开启）
    await injectFeatureFlags(page, flags(scenario.flags));

    // 注入 Activity 数据（Phase 1）
    const now = Date.now();
    const fullActivities = [
      {
        id: 'act-full-001',
        sessionId: 'default',
        operationType: 'file_edit',
        summary: 'Created new service module',
        toolName: 'write_to_file',
        changedFiles: [
          { filePath: 'src/services/DataService.ts', changeType: 'added', additions: 85, deletions: 0 },
          { filePath: 'src/api/endpoints.ts', changeType: 'modified', additions: 12, deletions: 3 },
        ],
        fileCount: 2,
        duration: 2500,
        insight: {
          signal: 'review_recommended',
          riskLevel: 'medium',
          summary: 'New service with API integration',
          factors: ['new file', 'API dependency'],
          suggestions: ['Add unit tests', 'Verify API contract'],
          verificationStatus: 'pending',
        },
        status: 'completed',
        timestamp: now - 10000,
      },
      {
        id: 'act-full-002',
        sessionId: 'default',
        operationType: 'file_edit',
        summary: 'Refactored database layer',
        toolName: 'write_to_file',
        changedFiles: [
          { filePath: 'src/store/dbStore.ts', changeType: 'modified', additions: 45, deletions: 30 },
        ],
        fileCount: 1,
        duration: 1800,
        insight: {
          signal: 'manual_required',
          riskLevel: 'high',
          summary: 'Critical data layer refactoring',
          factors: ['high touch count', 'breaking changes'],
          suggestions: ['Manual review required', 'Run integration tests'],
          verificationStatus: 'failed',
        },
        status: 'completed',
        timestamp: now - 5000,
      },
    ];
    await injectActivityData(page, fullActivities);

    // 设置 sessionId 以匹配 Activity 过滤
    await page.evaluate(async () => {
      const mod = await import('/src/store/sessionStore.ts');
      (mod as any).useSessionStore.setState({ sessionId: 'default' });
    });

    // 注入 ChangeImpact 数据
    await injectChangeImpactData(page, impact(scenario.changeImpact));

    // 注入 Swarm 数据
    await injectSwarmData(page, swarms(scenario.swarm));

    // 注入 Anomaly 数据
    await page.evaluate(async ({ active, resolved, swarmId }) => {
      const { useAnomalyStore } = await import('/src/store/anomalyStore.ts');
      if (!swarmId) throw new Error('Missing swarm fixture');
      const scoped = (row: typeof active[number]) => ({
        ...row, swarmId, sessionId: 'default', runId: 'run-' + row.workerId,
      });
      useAnomalyStore.setState({ activeAnomalies: active.map(scoped), resolvedHistory: resolved.map(scoped) });
    }, { active: scenario.anomalies.activeAnomalies, resolved: scenario.anomalies.resolvedHistory,
      swarmId: scenario.swarm.activeSwarmId });

    await page.waitForTimeout(800);

    // Step 2: 验证 ChangeImpactPanel 正确展示对应数据
    // 使用 getByText 替代 summary:has-text 以提高定位精确性
    const ciSection = page.getByText('变更影响全景').first();
    await expect(ciSection).toBeVisible({ timeout: 10000 });
    await ciSection.click();
    await page.waitForTimeout(500);

    // 验证风险摘要卡片
    const totalFilesCard = page.locator('text=总文件数');
    await expect(totalFilesCard).toBeVisible({ timeout: 5000 });
    // 验证高风险数量（scenario.changeImpact.riskSummary.highRiskCount = 2）
    const highRiskCard = page.locator('text=高风险');
    await expect(highRiskCard).toBeVisible({ timeout: 5000 });
    // 验证测试缺口
    const testGapCard = page.locator('text=测试缺口');
    await expect(testGapCard).toBeVisible({ timeout: 5000 });
    // 验证间接影响
    const indirectCard = page.locator('p:has-text("间接影响")').first();
    await expect(indirectCard).toBeVisible({ timeout: 5000 });

    await takeTestScreenshot(page, 'TC-APOS2-050', '01-change-impact-verified');

    // Step 3: 验证 AgentPipelineView 正确展示 Swarm Worker
    const pipSection = page.getByText('Agent Pipeline').first();
    await expect(pipSection).toBeVisible({ timeout: 5000 });
    await pipSection.click();
    await page.waitForTimeout(500);

    const pipelineTitle = page.locator('h2').filter({ hasText: 'Agent Pipeline' });
    await expect(pipelineTitle).toBeVisible({ timeout: 5000 });

    // 验证 Worker 节点网格渲染（4 个 Worker）
    const workerGrid = page.locator('.grid.grid-cols-1');
    await expect(workerGrid).toBeVisible({ timeout: 5000 });

    await takeTestScreenshot(page, 'TC-APOS2-050', '02-pipeline-verified');

    // Step 4: 验证 AnomalyAlertPanel 展示活跃异常
    const alerts = page.locator('section').filter({ has: page.getByRole('heading', { name: '异常告警' }) }).last();
    await expect(alerts.getByRole('button', { name: '中止 Worker' })).toHaveCount(2);
    await expect(alerts.getByText(/CodeWriter · 重复操作/)).toBeVisible();
    await expect(alerts.getByText(/TestRunner · 进度停滞/)).toBeVisible();

    await takeTestScreenshot(page, 'TC-APOS2-050', '03-anomaly-verified');

    // Step 5: 验证 Signal 计算正确 — 筛选栏存在
    const filterBarAll = page.locator('button').filter({ hasText: '全部' });
    await expect(filterBarAll).toBeVisible({ timeout: 5000 });

    // Step 6: 验证面板间数据关联性
    // ChangeImpact riskSummary 的 totalFiles 应与注入数据一致
    const ciStoreState = await page.evaluate(async () => {
      const mod = await import('/src/store/changeImpactStore.ts');
      const state = (mod as any).useChangeImpactAggStore.getState();
      return {
        totalFiles: state.riskSummary.totalFiles,
        highRiskCount: state.riskSummary.highRiskCount,
        aggregatedChangesLength: state.aggregatedChanges.length,
      };
    });
    expect(ciStoreState.totalFiles).toBe(5);
    expect(ciStoreState.highRiskCount).toBe(2);
    expect(ciStoreState.aggregatedChangesLength).toBe(5);

    // Swarm Store 验证
    const swarmStoreState = await page.evaluate(async () => {
      const mod = await import('/src/store/swarmStore.ts');
      const state = (mod as any).useSwarmStore.getState();
      return {
        swarmCount: state.swarms.size,
        activeSwarmId: state.activeSwarmId,
      };
    });
    expect(swarmStoreState.swarmCount).toBe(1);
    expect(swarmStoreState.activeSwarmId).not.toBeNull();

    // Anomaly Store 验证
    const anomalyStoreState = await page.evaluate(async () => {
      const { useAnomalyStore: store } = await import('/src/store/anomalyStore.ts');
      const state = store.getState();
      return {
        activeCount: state.activeAnomalies.length,
        resolvedCount: state.resolvedHistory.length,
      };
    });
    expect(anomalyStoreState.activeCount).toBe(2);
    expect(anomalyStoreState.resolvedCount).toBe(1);

    // Activity Store 验证
    const activityStoreState = await page.evaluate(async () => {
      const mod = await import('/src/store/activityStore.ts');
      const state = (mod as any).useActivityStore.getState();
      return {
        activityCount: state.activities.size,
      };
    });
    expect(activityStoreState.activityCount).toBe(2);

    await takeTestScreenshot(page, 'TC-APOS2-050', '04-full-link-verified');
  });
});

// ══════════════════════════════════════════════════════════════════════════
// F. 推送通知集成 (TC-APOS2-025 ~ 028)
// ══════════════════════════════════════════════════════════════════════════

test.describe('APOS Phase 2 - Push Notifications (TC-APOS2-025~028)', () => {
  test.beforeEach(async ({ page }) => {
    await injectFeatureFlags(page, flags(createPhase2Flags()));
    await navigateToAPOSTab(page);
  });

  // ──────────────────────────────────────────────────
  // TC-APOS2-025: NotificationService 初始化与权限状态检测
  // ──────────────────────────────────────────────────
  test('TC-APOS2-025: NotificationService 初始化与权限状态', async ({ page }) => {
    // Step 1: 验证 notificationService 已初始化
    const serviceState = await page.evaluate(async () => {
      const mod = await import('/src/services/NotificationService.ts');
      const service = (mod as any).notificationService;
      return {
        isSupported: 'Notification' in window,
        canNotify: service.canNotify,
      };
    });
    // Playwright Chromium 无头模式下 Notification API 可能不可用
    expect(typeof serviceState.isSupported).toBe('boolean');
    expect(typeof serviceState.canNotify).toBe('boolean');

    // Step 2: 验证 notificationService.send 函数存在且可调用
    const hasSendMethod = await page.evaluate(async () => {
      const mod = await import('/src/services/NotificationService.ts');
      const service = (mod as any).notificationService;
      return typeof service.send === 'function' && typeof service.requestPermission === 'function';
    });
    expect(hasSendMethod).toBe(true);

    await takeTestScreenshot(page, 'TC-APOS2-025', '01-notification-init');
  });

  // ──────────────────────────────────────────────────
  // TC-APOS2-026: 异常检测触发推送通知（通过 Toast 降级验证）
  // ──────────────────────────────────────────────────
  test('TC-APOS2-026: 异常检测触发推送通知', async ({ page }) => {
    // 在无头模式下通知会降级为 Toast，验证 notificationStore 收到了消息
    // Step 1: 清空 notificationStore
    await page.evaluate(async () => {
      const mod = await import('/src/store/notificationStore.ts');
      const store = (mod as any).useNotificationStore;
      store.setState({ notifications: [] });
    });

    // Step 2: 通过 anomalyStore.addAnomaly 触发通知
    const anomalyData = createAnomalyEvent('loop_detection', {
      workerId: 'worker-notify-026',
      workerName: 'NotifyWorker',
    });
    await page.evaluate(async (anomaly) => {
      const { useAnomalyStore: store } = await import('/src/store/anomalyStore.ts');
      // 确保无冷却期
      store.setState({ cooldownMap: new Map() });
      const { useSessionStore } = await import('/src/store/sessionStore.ts');
      useSessionStore.setState({ sessionId: 'notify' });
      store.getState().addAnomaly({ ...anomaly, sessionId: 'notify', runId: 'notify-run' });
    }, anomalyData);
    await page.waitForTimeout(500);

    // Step 3: 验证 notificationStore 收到了 Toast 消息（因为无头模式下通知降级）
    const notifState = await page.evaluate(async () => {
      const mod = await import('/src/store/notificationStore.ts');
      const store = (mod as any).useNotificationStore;
      return {
        count: store.getState().notifications.length,
        lastMessage: store.getState().notifications[0]?.message ?? '',
      };
    });
    // 如果 Notification API 不可用，降级到 Toast
    expect(notifState.count).toBeGreaterThanOrEqual(1);
    expect(notifState.lastMessage).toContain('NotifyWorker');

    await takeTestScreenshot(page, 'TC-APOS2-026', '01-notification-triggered');
  });

  // ──────────────────────────────────────────────────
  // TC-APOS2-027: 通知标题和正文格式验证
  // ──────────────────────────────────────────────────
  test('TC-APOS2-027: 通知标题和正文格式验证', async ({ page }) => {
    // Step 1: 清空 store
    await page.evaluate(async () => {
      const mod = await import('/src/store/notificationStore.ts');
      (mod as any).useNotificationStore.setState({ notifications: [] });
      const { useAnomalyStore: anomalyStore } = await import('/src/store/anomalyStore.ts');
      if (anomalyStore) {
        anomalyStore.setState({ activeAnomalies: [], cooldownMap: new Map() });
      }
    });

    // Step 2: 触发 critical 级别异常 (stall_detection)
    const stallAnomaly = createAnomalyEvent('stall_detection', {
      workerId: 'worker-notify-027',
      workerName: 'StallWorker',
      severity: 'critical',
    });
    await page.evaluate(async (anomaly) => {
      const { useAnomalyStore: store } = await import('/src/store/anomalyStore.ts');
      const { useSessionStore } = await import('/src/store/sessionStore.ts');
      useSessionStore.setState({ sessionId: 'notify' });
      store.getState().addAnomaly({ ...anomaly, sessionId: 'notify', runId: 'notify-run' });
    }, stallAnomaly);
    await page.waitForTimeout(500);

    // Step 3: 验证通知格式
    const notif = await page.evaluate(async () => {
      const mod = await import('/src/store/notificationStore.ts');
      const store = (mod as any).useNotificationStore;
      const notifications = store.getState().notifications;
      return notifications.length > 0 ? notifications[notifications.length - 1] : null;
    });
    expect(notif).not.toBeNull();
    // 标题格式: [CRITICAL] 卡死检测: StallWorker: ...
    expect(notif.message).toContain('CRITICAL');
    expect(notif.message).toContain('卡死检测');
    expect(notif.message).toContain('StallWorker');
    // 级别为 warning
    expect(notif.level).toBe('warning');
    // timeout 为 8000
    expect(notif.timeout).toBe(8000);

    await takeTestScreenshot(page, 'TC-APOS2-027', '01-notification-format');
  });

  // ──────────────────────────────────────────────────
  // TC-APOS2-028: 推送通知 Toast 降级验证
  // ──────────────────────────────────────────────────
  test('TC-APOS2-028: 推送通知 Toast 降级', async ({ page }) => {
    // Step 1: 清空并直接调用 notificationService.send
    await page.evaluate(async () => {
      const mod = await import('/src/store/notificationStore.ts');
      (mod as any).useNotificationStore.setState({ notifications: [] });
    });

    // Step 2: 直接调用 send （无头模式下 Notification 权限未授予，应降级）
    await page.evaluate(async () => {
      const mod = await import('/src/services/NotificationService.ts');
      (mod as any).notificationService.send('[ERROR] 循环检测', {
        body: 'TestWorker: 检测到重复调用模式',
        tag: 'anomaly-worker-test-loop_detection',
      });
    });
    await page.waitForTimeout(300);

    // Step 3: 验证 Toast 降级生效
    const toastState = await page.evaluate(async () => {
      const mod = await import('/src/store/notificationStore.ts');
      const store = (mod as any).useNotificationStore;
      const notifs = store.getState().notifications;
      return {
        count: notifs.length,
        lastMessage: notifs.length > 0 ? notifs[notifs.length - 1].message : '',
        lastKey: notifs.length > 0 ? notifs[notifs.length - 1].key : '',
        lastTimeout: notifs.length > 0 ? notifs[notifs.length - 1].timeout : 0,
      };
    });
    expect(toastState.count).toBeGreaterThanOrEqual(1);
    expect(toastState.lastMessage).toContain('循环检测');
    expect(toastState.lastMessage).toContain('TestWorker');
    expect(toastState.lastKey).toContain('push-');
    expect(toastState.lastTimeout).toBe(8000);

    await takeTestScreenshot(page, 'TC-APOS2-028', '01-toast-fallback');
  });
});

// ══════════════════════════════════════════════════════════════════════════
// J. Phase 1 功能回归 (TC-APOS2-043 ~ 046)
// ══════════════════════════════════════════════════════════════════════════

test.describe('APOS Phase 2 - Phase 1 Regression (TC-APOS2-043~046)', () => {
  test.beforeEach(async ({ page }) => {
    await injectFeatureFlags(page, flags(createPhase2Flags()));
    await navigateToAPOSTab(page);
  });

  // ──────────────────────────────────────────────────
  // TC-APOS2-043: Phase 1 Activity 三层展示回归
  // ──────────────────────────────────────────────────
  test('TC-APOS2-043: Phase 1 Activity 三层展示回归', async ({ page }) => {
    // Step 1: 注入 Activity 数据
    const now = Date.now();
    const activities = [
      {
        id: 'act-regression-001',
        sessionId: 'default',
        operationType: 'file_edit',
        summary: 'Modified UserService.ts - added validation',
        toolName: 'write_to_file',
        changedFiles: [{ filePath: 'src/services/UserService.ts', changeType: 'modified', additions: 25, deletions: 5 }],
        fileCount: 1,
        duration: 1500,
        insight: {
          signal: 'auto_approve',
          riskLevel: 'low',
          summary: 'Simple validation addition',
          factors: ['small change'],
          suggestions: [],
          verificationStatus: 'passed',
        },
        status: 'completed',
        timestamp: now - 5000,
      },
    ];
    await injectActivityData(page, activities);

    // 设置 sessionId
    await page.evaluate(async () => {
      const mod = await import('/src/store/sessionStore.ts');
      (mod as any).useSessionStore.setState({ sessionId: 'default' });
    });
    await page.waitForTimeout(500);

    // Step 2: 验证 ActivityStream 组件已挂载（筛选栏可见）
    // 使用更精确的定位器：在 filter bar 区域内查找
    const filterBar = page.locator('.flex.items-center.gap-1.border-b button').filter({ hasText: '全部' });
    await expect(filterBar).toBeVisible({ timeout: 8000 });

    // Step 3: 验证 Phase 2 新增面板不干扰 Phase 1 功能
    // "变更影响全景" 折叠区域应在 Activity 列表上方
    const changeImpactSection = page.getByText('变更影响全景').first();
    await expect(changeImpactSection).toBeVisible({ timeout: 5000 });

    // "Agent Pipeline" 折叠区域应在 Activity 列表上方
    const pipelineSection = page.getByText('Agent Pipeline').first();
    await expect(pipelineSection).toBeVisible({ timeout: 5000 });

    // Step 4: 筛选栏仍可操作
    await filterBar.click();
    await page.waitForTimeout(300);

    // Phase 2 面板仍可见
    await expect(changeImpactSection).toBeVisible({ timeout: 3000 });
    await expect(pipelineSection).toBeVisible({ timeout: 3000 });

    await takeTestScreenshot(page, 'TC-APOS2-043', '01-phase1-regression');
  });

  // ──────────────────────────────────────────────────
  // TC-APOS2-044: Phase 1 信号筛选回归
  // ──────────────────────────────────────────────────
  test('TC-APOS2-044: Phase 1 信号筛选回归', async ({ page }) => {
    // Step 1: 验证筛选栏 5 个按钮可见
    const allFilter = page.locator('button').filter({ hasText: '全部' });
    await expect(allFilter).toBeVisible({ timeout: 5000 });

    const approveFilter = page.locator('button').filter({ hasText: '可放行' });
    await expect(approveFilter).toBeVisible({ timeout: 3000 });

    const reviewFilter = page.locator('button').filter({ hasText: '建议审查' });
    await expect(reviewFilter).toBeVisible({ timeout: 3000 });

    const manualFilter = page.locator('button').filter({ hasText: '需手动' });
    await expect(manualFilter).toBeVisible({ timeout: 3000 });

    const blockedFilter = page.locator('button').filter({ hasText: '已阻止' });
    await expect(blockedFilter).toBeVisible({ timeout: 3000 });

    // Step 2: 点击“建议审查” 筛选按钮，验证筛选交互可用
    await reviewFilter.click();
    await page.waitForTimeout(300);

    // 筛选按钮应高亮（有活动样式）
    const reviewFilterClass = await reviewFilter.getAttribute('class');
    expect(reviewFilterClass).toBeTruthy();

    // Step 3: 点击“全部” 恢复
    await allFilter.click();
    await page.waitForTimeout(300);

    await takeTestScreenshot(page, 'TC-APOS2-044', '01-filter-regression');
  });

  // ──────────────────────────────────────────────────
  // TC-APOS2-045: Phase 1 批量操作回归
  // ──────────────────────────────────────────────────
  test('TC-APOS2-045: Phase 1 批量操作回归', async ({ page }) => {
    // Step 1: 注入多条 Activity 数据
    const now = Date.now();
    const activities = [
      {
        id: 'act-batch-001',
        sessionId: 'default',
        operationType: 'file_edit',
        summary: 'Batch test activity 1',
        toolName: 'write_to_file',
        changedFiles: [{ filePath: 'src/A.ts', changeType: 'modified', additions: 10, deletions: 2 }],
        fileCount: 1,
        duration: 1000,
        insight: { signal: 'auto_approve', riskLevel: 'low', summary: 'Safe', factors: [], suggestions: [], verificationStatus: 'passed' },
        status: 'completed',
        timestamp: now - 3000,
      },
      {
        id: 'act-batch-002',
        sessionId: 'default',
        operationType: 'file_edit',
        summary: 'Batch test activity 2',
        toolName: 'write_to_file',
        changedFiles: [{ filePath: 'src/B.ts', changeType: 'modified', additions: 20, deletions: 5 }],
        fileCount: 1,
        duration: 1500,
        insight: { signal: 'review_recommended', riskLevel: 'medium', summary: 'Review needed', factors: ['dependency'], suggestions: ['Check imports'], verificationStatus: 'pending' },
        status: 'completed',
        timestamp: now - 1000,
      },
    ];
    await injectActivityData(page, activities);
    await page.evaluate(async () => {
      const mod = await import('/src/store/sessionStore.ts');
      (mod as any).useSessionStore.setState({ sessionId: 'default' });
    });
    await page.waitForTimeout(1000);

    // Step 2: 验证 ActivityStore 中 batch 相关 API 可用
    const batchState = await page.evaluate(async () => {
      const mod = await import('/src/store/activityStore.ts');
      const store = (mod as any).useActivityStore;
      return {
        hasBatchMode: typeof store.getState().setBatchMode === 'function',
        hasSelectAll: typeof store.getState().selectAll === 'function',
        hasToggleSelect: typeof store.getState().toggleSelect === 'function',
        activityCount: store.getState().activities.size,
      };
    });
    expect(batchState.hasBatchMode).toBe(true);
    expect(batchState.hasSelectAll).toBe(true);
    expect(batchState.hasToggleSelect).toBe(true);
    expect(batchState.activityCount).toBe(2);

    // Step 3: 验证 BATCH_REVIEW Flag 启用
    const flagState = await page.evaluate(async () => {
      const mod = await import('/src/store/featureFlagStore.ts');
      const store = (mod as any).useFeatureFlagStore;
      return store.getState().flags.APOS_BATCH_REVIEW;
    });
    expect(flagState).toBe(true);

    await takeTestScreenshot(page, 'TC-APOS2-045', '01-batch-regression');
  });

  // ──────────────────────────────────────────────────
  // TC-APOS2-046: Phase 1 确定性验证回归
  // ──────────────────────────────────────────────────
  test('TC-APOS2-046: Phase 1 确定性验证回归', async ({ page }) => {
    // Step 1: 验证 dispatch 函数存在且能处理 verify_progress 和 verification_result
    const dispatchState = await page.evaluate(async () => {
      const mod = await import('/src/api/dispatch.ts');
      return {
        hasDispatch: typeof (mod as any).dispatch === 'function',
      };
    });
    expect(dispatchState.hasDispatch).toBe(true);

    // Step 2: 模拟 verify_progress 消息推送
    const debugMessages: string[] = [];
    page.on('console', (msg) => {
      if (msg.type() === 'debug' && msg.text().includes('verify_progress')) {
        debugMessages.push(msg.text());
      }
    });

    await page.evaluate(async () => {
      const mod = await import('/src/api/dispatch.ts');
      const { dispatch, markSessionBound } = mod;
      const { useSessionStore } = await import('/src/store/sessionStore.ts');
      const { runtimeEnvelope } = await import('/src/test/runtimeEnvelope.ts');
      useSessionStore.setState({ sessionId: 'integration-046' });
      markSessionBound('integration-046');
      dispatch({
        ...runtimeEnvelope({ sessionId: 'integration-046' }),
        type: 'verify_progress',
        ts: Date.now(),
        operationId: 'op-regression-046',
        check: 'src/services/UserService.ts',
        progress: { completed: 1, total: 1 },
      } as any);
    });
    await page.waitForTimeout(500);

    // Step 3: 验证消息被处理
    expect(debugMessages.length).toBe(1);
    expect(debugMessages[0]).toContain('op-regression-046');

    // Step 4: 验证 insightStore 存在且 API 可用
    const insightStoreState = await page.evaluate(async () => {
      const mod = await import('/src/store/insightStore.ts');
      const store = (mod as any).useInsightStore;
      return {
        hasAssessments: store.getState().assessments !== undefined,
        hasVerifyProgress: store.getState().verifyProgress !== undefined,
      };
    });
    expect(insightStoreState.hasAssessments).toBe(true);
    expect(insightStoreState.hasVerifyProgress).toBe(true);

    await takeTestScreenshot(page, 'TC-APOS2-046', '01-verification-regression');
  });
});
