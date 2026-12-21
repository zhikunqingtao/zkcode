/**
 * McpStore — MCP 工具状态管理 + 健康状态管理 + 资源发现
 * SPEC: §8.3 Store #11
 * 持久化: 否 (从后端 mcp_tool_update / mcp_health_status 加载)
 */

import { create } from 'zustand';
import { immer } from 'zustand/middleware/immer';
import { subscribeWithSelector } from 'zustand/middleware';
import type { McpToolProgressPayload, McpTool, McpResource, McpResourceContent, McpPrompt, McpPromptExecuteResult } from '@/types';

/** MCP 服务器健康状态 */
export interface McpHealthState {
    serverName: string;
    status: string;            // CONNECTED | DEGRADED | FAILED | PENDING
    consecutiveFailures: number;
    lastSuccessfulPing: number | null;  // epoch millis
    timestamp: number;         // 事件时间戳
}

/** M4 MCP 工具调用 inflight 进度 */
export type McpInflightCall = Pick<McpToolProgressPayload, 'runId' | 'toolUseId' | 'progress' | 'total'>;

export interface McpStoreState {
    mcpTools: Map<string, McpTool[]>;
    /** MCP 服务器健康状态映射 (serverName → McpHealthState) */
    mcpHealthStates: Map<string, McpHealthState>;
    /** M4 当前正在执行的 MCP 工具调用 (progressToken → McpInflightCall) */
    inflightMcpCalls: Map<string, McpInflightCall>;
    /** MCP 资源列表，按服务器分组 */
    resources: Map<string, McpResource[]>;
    /** 当前选中的资源 */
    selectedResource: McpResource | null;
    /** 当前资源内容 */
    resourceContent: string | null;
    /** 资源加载状态 */
    loadingResources: boolean;

    // ── Prompt 发现状态 ──
    prompts: McpPrompt[];
    selectedPrompt: McpPrompt | null;
    promptResult: McpPromptExecuteResult | null;
    loadingPrompts: boolean;
    promptLoadError: string | null;
    removeServiceDiscovery: (serverName: string) => void;
    executingPrompt: boolean;

    updateMcpTools: (data: { serverId: string; tools: McpTool[] }) => void;
    clearServerTools: (serverId: string) => void;
    /** 更新 MCP 服务器健康状态 */
    updateHealthStatus: (data: McpHealthState) => void;
    /** M4 更新工具调用进度（收到 mcp_tool_progress 时调用） */
    updateMcpProgress: (data: McpToolProgressPayload) => void;
    /** M4 移除 inflight 进度（工具调用结束后调用） */
    removeMcpProgress: (progressToken: string) => void;
    /** 从后端获取所有 MCP 资源 */
    fetchResources: (server?: string) => Promise<void>;
    /** 读取指定资源内容 */
    readResource: (uri: string, server: string) => Promise<string | null>;
    /** 重连指定 MCP 服务器 */
    reconnectServer: (server: string) => Promise<boolean>;
    /** 选中资源 */
    selectResource: (resource: McpResource | null) => void;

    // ── Prompt 方法 ──
    fetchPrompts: (server?: string) => Promise<void>;
    executePrompt: (name: string, serverName: string, args: Record<string, string>) => Promise<void>;
    selectPrompt: (prompt: McpPrompt | null) => void;
    clearPromptResult: () => void;
}

let promptListRevision = 0;
let promptExecutionRevision = 0;

function parsePrompts(payload: { prompts?: Record<string, McpPrompt[]> }): McpPrompt[] {
    if (!payload.prompts || typeof payload.prompts !== 'object' || Array.isArray(payload.prompts)) {
        throw new Error('提示模板目录无效');
    }
    return Object.entries(payload.prompts).flatMap(([serverName, list]) => {
        if (!Array.isArray(list)) throw new Error('提示模板列表无效');
        const names = new Set<string>();
        return list.map(prompt => {
            if (!serverName || prompt?.serverName !== serverName || typeof prompt.name !== 'string' ||
                !prompt.name.trim() || names.has(prompt.name) || !Array.isArray(prompt.arguments) ||
                (prompt.description != null && typeof prompt.description !== 'string') ||
                prompt.arguments.some(arg => typeof arg?.name !== 'string' || !arg.name.trim() ||
                    (arg.description != null && typeof arg.description !== 'string') ||
                    (arg.required != null && typeof arg.required !== 'boolean')) ||
                new Set(prompt.arguments.map(arg => arg.name)).size !== prompt.arguments.length) {
                throw new Error('提示模板定义无效');
            }
            names.add(prompt.name);
            return {
                serverName, name: prompt.name, description: prompt.description ?? '',
                arguments: prompt.arguments.map(arg => ({
                    name: arg.name, required: arg.required ?? false, description: arg.description ?? '',
                })),
            };
        });
    });
}

export const useMcpStore = create<McpStoreState>()(
    subscribeWithSelector(immer((set, get) => ({
        mcpTools: new Map(),
        mcpHealthStates: new Map(),
        inflightMcpCalls: new Map(),
        resources: new Map(),
        selectedResource: null,
        resourceContent: null,
        loadingResources: false,
        prompts: [],
        selectedPrompt: null,
        promptResult: null,
        loadingPrompts: false,
        promptLoadError: null,
        executingPrompt: false,

        updateMcpTools: (data) => set(d => {
            d.mcpTools.set(data.serverId, data.tools);
        }),
        clearServerTools: (id) => set(d => {
            d.mcpTools.delete(id);
        }),
        updateHealthStatus: (data) => set(d => {
            d.mcpHealthStates.set(data.serverName, data);
        }),
        updateMcpProgress: (data) => set(d => {
            if (!data.progressToken) return;
            if (data.terminal) {
                d.inflightMcpCalls.delete(data.progressToken);
                return;
            }
            // Remote labels and messages can contain user data. Keep only
            // the metrics needed by a live, unambiguously owned tool card.
            const { runId, toolUseId, progress, total } = data;
            if (runId && toolUseId) {
                d.inflightMcpCalls.set(data.progressToken, { runId, toolUseId, progress, total });
            }
        }),
        removeMcpProgress: (progressToken) => set(d => {
            d.inflightMcpCalls.delete(progressToken);
        }),
        selectResource: (resource) => set(d => {
            d.selectedResource = resource;
            d.resourceContent = null;
        }),

        fetchResources: async (server?: string) => {
            set(d => { d.loadingResources = true; });
            try {
                const params = server ? `?server=${encodeURIComponent(server)}` : '';
                const resp = await fetch(`/api/mcp/resources${params}`);
                if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
                const data = await resp.json();
                const grouped: Record<string, McpResource[]> = data.resources || {};
                set(d => {
                    for (const [serverName, resList] of Object.entries(grouped)) {
                        d.resources.set(serverName, resList as McpResource[]);
                    }
                });
            } catch (e) {
                console.error('[McpStore] fetchResources failed:', e);
            } finally {
                set(d => { d.loadingResources = false; });
            }
        },

        readResource: async (uri: string, server: string) => {
            try {
                const params = `?uri=${encodeURIComponent(uri)}&server=${encodeURIComponent(server)}`;
                const resp = await fetch(`/api/mcp/resources/read${params}`);
                if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
                const data: McpResourceContent = await resp.json();
                set(d => { d.resourceContent = data.content; });
                return data.content;
            } catch (e) {
                console.error('[McpStore] readResource failed:', e);
                return null;
            }
        },

        reconnectServer: async (server: string) => {
            try {
                const resp = await fetch(
                    `/api/mcp/reconnect?server=${encodeURIComponent(server)}`,
                    { method: 'POST' }
                );
                if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
                const data = await resp.json();
                return data.success === true;
            } catch (e) {
                console.error('[McpStore] reconnectServer failed:', e);
                return false;
            }
        },

        removeServiceDiscovery: serverName => {
            ++promptListRevision;
            if (get().selectedPrompt?.serverName === serverName) ++promptExecutionRevision;
            set(d => {
                d.mcpTools.delete(serverName);
                d.resources.delete(serverName);
                if (d.selectedResource?.serverName === serverName) {
                    d.selectedResource = null;
                    d.resourceContent = null;
                }
                d.loadingPrompts = false;
                d.prompts = d.prompts.filter(prompt => prompt.serverName !== serverName);
                if (d.selectedPrompt?.serverName === serverName) {
                    d.selectedPrompt = null;
                    d.promptResult = null;
                    d.executingPrompt = false;
                }
            });
        },

        fetchPrompts: async (server?: string) => {
            const revision = ++promptListRevision;
            set({ loadingPrompts: true, promptLoadError: null });
            try {
                const params = server ? '?server=' + encodeURIComponent(server) : '';
                const resp = await fetch('/api/mcp/prompts' + params);
                if (!resp.ok) throw new Error('提示模板请求失败');
                const prompts = parsePrompts(await resp.json());
                if (revision !== promptListRevision) return;
                const current = get().selectedPrompt;
                const selectedPrompt = current && prompts.find(item =>
                    item.name === current.name && item.serverName === current.serverName) || null;
                if (!selectedPrompt || JSON.stringify(selectedPrompt.arguments) !== JSON.stringify(current?.arguments)) {
                    ++promptExecutionRevision;
                    set({ promptResult: null, executingPrompt: false });
                }
                set({ prompts, selectedPrompt });
            } catch {
                if (revision !== promptListRevision) return;
                ++promptExecutionRevision;
                set({ prompts: [], selectedPrompt: null, promptResult: null, executingPrompt: false,
                    promptLoadError: '读取提示模板失败，请核对服务连接后刷新。' });
            } finally {
                if (revision === promptListRevision) set({ loadingPrompts: false });
            }
        },

        executePrompt: async (name, serverName, args) => {
            const { selectedPrompt, executingPrompt, loadingPrompts } = get();
            if (loadingPrompts || executingPrompt || selectedPrompt?.name !== name ||
                selectedPrompt.serverName !== serverName) return;
            const revision = ++promptExecutionRevision;
            // Only the selected server's declarations can leave this form.
            const values = Object.fromEntries(selectedPrompt.arguments.flatMap(({ name: key }) =>
                Object.hasOwn(args, key) ? [[key, args[key]]] : []));
            set({ executingPrompt: true, promptResult: null });
            try {
                const resp = await fetch('/api/mcp/prompts/execute', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ promptName: name, server: serverName, arguments: values }),
                });
                const result: McpPromptExecuteResult = await resp.json();
                if (revision !== promptExecutionRevision) return;
                if (!resp.ok || result.success !== true || result.serverName !== serverName ||
                    result.promptName !== name || !Array.isArray(result.messages) ||
                    result.messages.some(msg => typeof msg?.role !== 'string' || typeof msg.content !== 'string')) {
                    throw new Error('提示模板响应无效');
                }
                set({ promptResult: { success: true, serverName, promptName: name, messages: result.messages } });
            } catch {
                if (revision === promptExecutionRevision) set({ promptResult: {
                    success: false, serverName, promptName: name, error: '未取得匹配的提示模板结果，请核对参数与服务状态。',
                } });
            } finally {
                if (revision === promptExecutionRevision) set({ executingPrompt: false });
            }
        },

        selectPrompt: selectedPrompt => {
            ++promptExecutionRevision;
            set({ selectedPrompt, promptResult: null, executingPrompt: false });
        },
        clearPromptResult: () => set({ promptResult: null }),
    })))
);
