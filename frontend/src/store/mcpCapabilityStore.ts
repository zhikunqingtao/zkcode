import { create } from 'zustand';
import { subscribeWithSelector } from 'zustand/middleware';

export interface McpCapabilityDefinition {
  id: string;
  name?: string;
  toolName?: string;
  url: string;
  apiKeyConfig?: string;
  apiKeyDefault?: string;
  domain?: string;
  category?: string;
  briefDescription?: string;
  videoCallSummary?: string;
  description?: string;
  input?: Record<string, unknown>;
  output?: Record<string, unknown>;
  timeoutMs: number;
  enabled: boolean;
  videoCallEnabled: boolean;
  serverKey?: string;
  transportType?: string;
}

type TestResult = { status: 'reachable' | 'unreachable' | 'error' };

export interface McpCapabilityStoreState {
  capabilities: McpCapabilityDefinition[];
  domains: string[];
  activeDomain: string | null;
  loading: boolean;
  changing: string | null;
  error: string | null;
  total: number;
  enabledCount: number;
  testResults: Record<string, TestResult>;

  loadCapabilities: () => Promise<void>;
  setActiveDomain: (domain: string | null) => void;
  toggleCapability: (id: string, enabled: boolean) => Promise<{ status: string }>;
  updateCapability: (id: string, data: McpCapabilityDefinition) => Promise<boolean>;
  addCapability: (data: McpCapabilityDefinition) => Promise<boolean>;
  deleteCapability: (id: string) => Promise<boolean>;
  testCapability: (id: string) => Promise<TestResult>;
}

const endpoint = '/api/mcp/capabilities';

function toolPath(id: string) {
  if (!id || id === '.' || id === '..') throw new Error('工具标识无效');
  return endpoint + '/' + encodeURIComponent(id);
}

async function request(path: string, options?: RequestInit) {
  const response = await fetch(path, options);
  if (!response.ok) throw new Error('MCP 工具请求失败');
  return response.json();
}

// The Rust service omits optional fields. Preserve unmapped fields (including
// local access policy) on PUT, but always send the current URL dialect.
function normalizeCapability(value: unknown): McpCapabilityDefinition {
  if (!value || typeof value !== 'object') throw new Error('工具定义无效');
  const { sseUrl, ...raw } = value as McpCapabilityDefinition & { sseUrl?: string };
  if (typeof raw.id !== 'string' || !raw.id.trim() || typeof raw.enabled !== 'boolean' ||
      !Number.isSafeInteger(raw.timeoutMs) || typeof raw.videoCallEnabled !== 'boolean' ||
      [raw.name, raw.toolName, raw.domain, raw.briefDescription, raw.description, raw.serverKey,
        raw.transportType, raw.apiKeyConfig, raw.url, sseUrl].some(v => v != null && typeof v !== 'string')) {
    throw new Error('工具定义无效');
  }
  return { ...raw, url: raw.url ?? sseUrl ?? '' };
}

// Search and domain selection are views of a single unfiltered catalog. Even
// after a toggle the counts must include the tools outside the current filter.
function catalog(capabilities: McpCapabilityDefinition[], activeDomain: string | null) {
  const domains = [...new Set(capabilities.flatMap(cap => cap.domain ? [cap.domain] : []))].sort();
  return {
    capabilities, domains, total: capabilities.length,
    enabledCount: capabilities.filter(cap => cap.enabled).length,
    activeDomain: activeDomain && domains.includes(activeDomain) ? activeDomain : null,
    testResults: {},
  };
}

export const useMcpCapabilityStore = create<McpCapabilityStoreState>()(
  subscribeWithSelector((set, get) => {
    let revision = 0;
    const reload = async () => {
      const current = ++revision;
      set({ loading: true, error: null });
      try {
        const data = await request(endpoint);
        if (!Array.isArray(data.capabilities)) throw new Error('目录无效');
        const next = catalog(data.capabilities.map(normalizeCapability), get().activeDomain);
        if (data.total !== next.total || data.enabledCount !== next.enabledCount ||
            new Set(next.capabilities.map(cap => cap.id)).size !== next.total) throw new Error('目录不一致');
        if (current === revision) set(next);
      } catch {
        if (current === revision) set({ ...catalog([], null), error: '读取 MCP 工具目录失败，请刷新。' });
      } finally {
        if (current === revision) set({ loading: false });
      }
    };

    const mutate = async (id: string, operation: () => Promise<McpCapabilityDefinition[]>) => {
      if (get().changing !== null || get().loading) return false;
      set({ changing: id, error: null });
      try {
        const capabilities = await operation();
        set(catalog(capabilities, get().activeDomain));
        return true;
      } catch {
        // Connection setup can fail after the preference was persisted.
        // Reconcile via GET; never replay the write or infer rollback.
        await reload();
        set({ error: get().error
          ? '无法确认工具更改结果或读取最新目录，请刷新后核对。'
          : '工具更改未完整确认，已重新读取目录。请核对配置和服务状态。' });
        return false;
      } finally {
        set({ changing: null });
      }
    };

    const save = (id: string, data: McpCapabilityDefinition, method: 'POST' | 'PUT') =>
      mutate(id, async () => {
        const result = normalizeCapability(await request(method === 'POST' ? endpoint : toolPath(id), {
          method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(data),
        }));
        if (result.id !== id) throw new Error('工具保存回执不匹配');
        const current = get().capabilities;
        if (method === 'POST') return [...current.filter(cap => cap.id !== id), result];
        return current.map(cap => cap.id === id ? result : cap);
      });

    return {
      ...catalog([], null), loading: false, changing: null, error: null,
      loadCapabilities: async () => { if (get().changing === null) await reload(); },
      setActiveDomain: activeDomain => set({ activeDomain }),
      toggleCapability: async (id, enabled) => {
        let status = 'error';
        const confirmed = await mutate(id, async () => {
          const result = await request(toolPath(id) + '/toggle?enabled=' + enabled, { method: 'PATCH' });
          const valid = enabled
            ? ['connected', 'failed', 'needs_auth', 'pending', 'disabled', 'degraded', 'service_disabled']
            : ['disabled', 'service_disabled'];
          if (result.id !== id || result.enabled !== enabled || !valid.includes(result.status)) {
            throw new Error('工具开关回执不匹配');
          }
          status = result.status;
          return get().capabilities.map(cap => cap.id === id ? { ...cap, enabled } : cap);
        });
        return { status: confirmed ? status : 'error' };
      },
      updateCapability: (id, data) => save(id, data, 'PUT'),
      addCapability: data => save(data.id, data, 'POST'),
      deleteCapability: id => mutate(id, async () => {
        const result = await request(toolPath(id), { method: 'DELETE' });
        if (result.success !== true) throw new Error('工具删除回执无效');
        return get().capabilities.filter(cap => cap.id !== id);
      }),
      testCapability: async id => {
        if (get().changing !== null || get().loading) return { status: 'error' };
        set({ changing: id, error: null });
        let result: TestResult = { status: 'error' };
        try {
          const probe = await request(toolPath(id) + '/test', { method: 'POST' });
          if (probe.id === id && (probe.status === 'reachable' || probe.status === 'unreachable')) {
            result = { status: probe.status };
          }
        } catch {
          // A refused or failed probe is distinct from a successful "unreachable" response.
        } finally {
          set(state => ({ changing: null, testResults: { ...state.testResults, [id]: result } }));
        }
        return result;
      },
    };
  })
);
