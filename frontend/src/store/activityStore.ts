import { create } from 'zustand';
import { immer } from 'zustand/middleware/immer';
import { subscribeWithSelector } from 'zustand/middleware';
import type { ActivityData, ActivityFilter, Signal } from '@/types/apos';
import { DEFAULT_RETENTION_CONFIG } from '@/types/apos';
import { runActivityChecks, updateActivityDecision } from '@/api/activityApi';
import { useSessionStore } from '@/store/sessionStore';

interface ActivityStoreState {
  decisionRequests: Map<string, { pending: boolean; error?: string }>;
  checkProject: (id: string) => Promise<void>;
  checkingActivity?: string;
  submitDecision: (id: string, decision: 'approved' | 'rejected') => Promise<void>;
  activities: Map<string, ActivityData>;
  deniedToolUseIds: Set<string>;
  currentSessionId: string | null;
  expandedId: string | null;
  l3ActivityId: string | null;
  filter: ActivityFilter;
  selectedIds: Set<string>;
  batchMode: boolean;
  hasMoreHistory: boolean;
  totalActivityCount: number;
  historyCursor?: string;
  historyLoading: boolean;
  historyError?: string;
  generation: number;

  setCurrentSessionId: (sessionId: string) => void;
  clearForNewSession: () => void;
  addActivity: (activity: ActivityData) => void;
  updateActivity: (id: string, partial: Partial<ActivityData>) => void;
  attachInsight: (activityId: string, insight: ActivityData['insight']) => void;
  approveActivity: (id: string) => void;
  rejectActivity: (id: string) => void;
  markToolUseDenied: (toolUseId: string) => void;
  isToolUseDenied: (toolUseId: string) => boolean;
  setExpandedId: (id: string | null) => void;
  setL3ActivityId: (id: string | null) => void;
  setFilter: (filter: ActivityFilter) => void;
  toggleSelect: (id: string) => void;
  selectAll: () => void;
  selectAllSafe: () => void; // only auto_approve + review_recommended
  clearSelection: () => void;
  setBatchMode: (enabled: boolean) => void;
  restoreHistory: (sessionId: string, activities: ActivityData[], total?: number, hasMore?: boolean) => void;
  loadMoreActivities: () => Promise<void>;
  performRetention: () => void;
  clearAll: () => void;
}

export const useActivityStore = create<ActivityStoreState>()(
  subscribeWithSelector(immer((set, get) => ({
    activities: new Map(),
    decisionRequests: new Map(),
    deniedToolUseIds: new Set(),
    currentSessionId: null,
    expandedId: null,
    l3ActivityId: null,
    filter: {},
    selectedIds: new Set(),
    batchMode: false,
    hasMoreHistory: false,
    totalActivityCount: 0,
    historyLoading: false,
    generation: 0,

    setCurrentSessionId: (sessionId) => {
      if (get().currentSessionId !== sessionId) {
        get().clearAll();
        set(d => { d.currentSessionId = sessionId; });
      }
    },
    clearForNewSession: () => get().clearAll(),
    addActivity: (activity) => set(d => {
      const existing = d.activities.get(activity.id);
      if (existing && existing.decision !== undefined && activity.decision === undefined) {
        // 保留已有决策，避免 HMR/remount 时决策被清空
        d.activities.set(activity.id, { ...activity, decision: existing.decision });
      } else {
        // 工具执行被拒时清空变更，保留人工审查的独立状态
        if (d.deniedToolUseIds.has(activity.id)) {
          d.activities.set(activity.id, {
            ...activity,
            changedFiles: [],
            fileCount: 0,
            status: 'error',
          });
        } else {
          d.activities.set(activity.id, activity);
        }
      }
    }),
    updateActivity: (id, partial) => set(d => {
      const existing = d.activities.get(id);
      if (existing) {
        // insight 字段需要完整替换以让 Immer 正确追踪嵌套变化
        if ('insight' in partial && partial.insight !== undefined) {
          existing.insight = partial.insight;
        }
        // changedFiles 字段也需要完整替换（数组类型）
        if ('changedFiles' in partial && partial.changedFiles !== undefined) {
          existing.changedFiles = partial.changedFiles;
        }
        // 其他基本类型字段用 Object.assign 正常合并
        const { insight: _insight, changedFiles: _changedFiles, ...other } = partial;
        if (Object.keys(other).length > 0) {
          Object.assign(existing, other);
        }
      }
    }),
    attachInsight: (activityId, insight) => set(d => {
      const activity = d.activities.get(activityId);
      if (activity) activity.insight = insight;
    }),
    checkProject: async id => {
      const { generation, activities, checkingActivity } = get();
      const activity = activities.get(id);
      if (checkingActivity || !activity?.sessionId || !activity.runId || activity.sessionId !== useSessionStore.getState().sessionId) return;
      const { sessionId, runId } = activity;
      set(d => {
        d.checkingActivity = id;
        const current = d.activities.get(id);
        if (current) delete current.projectCheck;
      });
      try {
        const result = await runActivityChecks(sessionId, runId);
        if (generation !== get().generation || sessionId !== useSessionStore.getState().sessionId) return;
        get().updateActivity(id, { projectCheck: result });
      } catch (err) {
        if (generation !== get().generation || sessionId !== useSessionStore.getState().sessionId) return;
        const message = err instanceof Error && err.name === 'Error' ? err.message : '无法确认结果，请先核对运行记录';
        get().updateActivity(id, { projectCheck: { summary: message, verificationStatus: 'failed' } });
      } finally {
        if (generation === get().generation) set(d => { d.checkingActivity = undefined; });
      }
    },
    approveActivity: id => { void get().submitDecision(id, 'approved'); },
    rejectActivity: id => { void get().submitDecision(id, 'rejected'); },
    submitDecision: async (id, decision) => {
      if (get().decisionRequests.get(id)?.pending) return;
      const activity = get().activities.get(id);
      if (!activity || activity.decision !== undefined) return;
      const sessionId = activity.sessionId;
      if (!sessionId) {
        set(d => { d.decisionRequests.set(id, { pending: false, error: '缺少所属会话，无法提交' }); });
        return;
      }
      const generation = get().generation;
      set(d => { d.decisionRequests.set(id, { pending: true }); });
      try {
        await updateActivityDecision(id, decision, sessionId);
        set(d => {
          if (generation !== d.generation) return;
          const current = d.activities.get(id);
          if (current?.sessionId === sessionId) current.decision = decision;
          d.decisionRequests.delete(id);
        });
      } catch (error) {
        if (generation !== get().generation) return;
        set(d => { d.decisionRequests.set(id, { pending: false, error: error instanceof Error ? error.message : '提交失败，请重试' }); });
      }
    },
    markToolUseDenied: (toolUseId) => set(d => {
      d.deniedToolUseIds.add(toolUseId);
      // 如果 Activity 已存在，立即清除 changedFiles 并标记为拒绝
      const existing = d.activities.get(toolUseId);
      if (existing) {
        existing.changedFiles = [];
        existing.fileCount = 0;
        existing.status = 'error';
      }
    }),
    isToolUseDenied: (toolUseId) => {
      return get().deniedToolUseIds.has(toolUseId);
    },
    setExpandedId: (id) => set(d => { d.expandedId = id; }),
    setL3ActivityId: (id) => set(d => { d.l3ActivityId = id; }),
    setFilter: (filter) => set(d => { d.filter = filter; }),
    toggleSelect: (id) => set(d => {
      if (d.selectedIds.has(id)) d.selectedIds.delete(id);
      else if (d.activities.get(id)?.decision === undefined && d.activities.has(id)) d.selectedIds.add(id);
    }),
    selectAll: () => set(d => {
      d.activities.forEach((a, id) => { if (a.decision === undefined) d.selectedIds.add(id); });
    }),
    selectAllSafe: () => set(d => {
      d.activities.forEach((a, id) => {
        if (a.decision === undefined && (a.insight?.signal === 'auto_approve' || a.insight?.signal === 'review_recommended')) {
          d.selectedIds.add(id);
        }
      });
    }),
    clearSelection: () => set(d => { d.selectedIds.clear(); }),
    setBatchMode: (enabled) => set(d => {
      d.batchMode = enabled;
      if (!enabled) d.selectedIds.clear();
    }),
    restoreHistory: (sessionId, activities, total, hasMore) => {
      get().clearAll();
      set(d => {
        d.currentSessionId = sessionId;
        for (const row of activities) {
          if (row.sessionId && row.sessionId !== sessionId) continue;
          d.activities.set(row.id, { ...row, sessionId, changedFiles: row.changedFiles ?? [] });
        }
        d.totalActivityCount = total ?? d.activities.size;
        d.historyCursor = activities.at(-1)?.invocationId;
        d.hasMoreHistory = !!hasMore && !!d.historyCursor;
      });
    },

    loadMoreActivities: async () => {
      const { currentSessionId: sessionId, historyCursor: before, hasMoreHistory, historyLoading, generation } = get();
      if (!sessionId || !before || !hasMoreHistory || historyLoading || useSessionStore.getState().sessionId !== sessionId) return;
      const current = () => generation === get().generation && useSessionStore.getState().sessionId === sessionId;
      set(d => { d.historyLoading = true; d.historyError = undefined; });
      try {
        const query = new URLSearchParams({ before, limit: '50' });
        const response = await fetch(`/api/sessions/${encodeURIComponent(sessionId)}/activities?${query}`, {
          headers: { 'X-Session-Id': sessionId }, signal: AbortSignal.timeout(15000),
        });
        if (!response.ok) throw new Error(`无法读取历史记录（HTTP ${response.status}）`);
        const { activities, total, hasMore } = await response.json();
        if (!current()) return;
        if (!Array.isArray(activities) || activities.length > 50 || typeof hasMore !== 'boolean'
          || !Number.isSafeInteger(total) || total < activities.length
          || activities.some(row => !row?.id || !row.invocationId || row.sessionId !== sessionId)
          || (hasMore && (!activities.length || activities.at(-1).invocationId === before))) {
          throw new Error('历史记录与当前会话或分页位置不一致');
        }
        set(d => {
          for (const row of activities as ActivityData[]) {
            if (!d.activities.has(row.id)) d.activities.set(row.id, { ...row, changedFiles: row.changedFiles ?? [] });
          }
          d.historyCursor = activities.at(-1)?.invocationId;
          d.hasMoreHistory = hasMore;
          d.totalActivityCount = total;
        });
      } catch (error) {
        if (current()) set(d => { d.historyError = error instanceof Error ? error.message : '读取失败'; });
      } finally {
        if (generation === get().generation) set(d => { d.historyLoading = false; });
      }
    },
    performRetention: () => set(d => {
      const config = DEFAULT_RETENTION_CONFIG;
      const entries = Array.from(d.activities.entries());
      if (entries.length <= config.maxCount) return;

      const now = Date.now();
      // 保护条件：signal 为 blocked/manual_required 且 (未完成或24h内)
      const protectedIds = new Set<string>();
      const protectedEntries: [string, ActivityData][] = [];
      const maxProtected = Math.floor(config.maxCount * 0.5); // 保护条目上限：最多占 50%

      // 按 timestamp DESC 排序后再遍历，确保较新/更重要的条目优先被保护
      const sortedEntries = [...entries].sort((a, b) => b[1].timestamp - a[1].timestamp);

      for (const [id, a] of sortedEntries) {
        if (protectedIds.size >= maxProtected) break;
        const hasProtectedSignal = config.protectedSignals.includes(a.insight?.signal as Signal);
        const isActiveOrRecent = a.status !== 'completed' || (now - a.timestamp) < config.autoArchiveAfterMs;
        if (hasProtectedSignal && isActiveOrRecent) {
          protectedIds.add(id);
          protectedEntries.push([id, a]);
        }
      }

      // 非保护条目：使用 Set 查找 O(1)
      const unprotectedEntries = entries.filter(([id]) => !protectedIds.has(id));
      const keepCount = Math.max(0, config.maxCount - protectedEntries.length);
      const kept = unprotectedEntries.sort((a, b) => b[1].timestamp - a[1].timestamp).slice(0, keepCount);

      d.activities = new Map([...protectedEntries, ...kept].sort((a, b) => a[1].timestamp - b[1].timestamp));
    }),
    clearAll: () => set(d => {
      d.generation++;
      d.checkingActivity = undefined;
      d.currentSessionId = null;
      d.batchMode = false;
      d.filter = {};
      d.decisionRequests.clear();
      d.historyCursor = undefined;
      d.historyError = undefined;
      d.hasMoreHistory = false;
      d.historyLoading = false;
      d.totalActivityCount = 0;
      d.activities.clear();
      d.deniedToolUseIds.clear();
      d.selectedIds.clear();
      d.expandedId = null;
      d.l3ActivityId = null;
    }),
  })))
);
