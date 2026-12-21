/**
 * MessageStore — 消息状态管理
 * SPEC: §8.3 Store #2
 * 持久化: 否 (从后端 session_restored 加载)
 */

import { create } from 'zustand';
import { immer } from 'zustand/middleware/immer';
import { subscribeWithSelector } from 'zustand/middleware';
import type { Message, ToolResult, ToolCallState, Usage, TokenWarningPayload } from '@/types';
import { UNRESOLVED_TOOL } from '@/types';
import { streamingStore, flushStreamingBuffer } from '@/hooks/useStreamingText';
import { generateUUID } from '@/utils/uuid';
import { belongsToRun, projectToolHistory } from './selectors/toolHistory';

export { belongsToRun } from './selectors/toolHistory';

export interface TokenBudgetState {
    pct: number;
    currentTokens: number;
    budgetTokens: number;
    visible: boolean;
}

export interface RecoveredToolCall {
    toolUseId: string;
    toolName: string;
    input: unknown;
    startedAt?: number;
    runtimePartitionKey?: string;
    phase?: 'preparing' | 'running';
}

export interface StreamingPartitionState {
    key: string;
    messageId: string;
    content: string;
    thinkingContent: string;
}

export interface FinalizeStreamOptions {
    /** The root Run ended without a replacement transcript. Keep its sealed messages visible. */
    endConversationRun?: boolean;
    /**
     * A terminal Agent event is the last boundary for its runtime partition.
     * Any invocation still shown as preparing/running at that point has missed
     * its terminal frame and must become a tombstone instead of a ghost tool.
     */
    closeActiveTools?: boolean;
    orphanedToolMessage?: string;
}

export const ROOT_RUNTIME_PARTITION = 'root';

/** Only the v4 dispatcher knows which source belongs to the conversation. */
function projectConversationStream(state: MessageStoreState, key: string) {
    const stream = state.streamingPartitions.get(key);
    state.conversationPartitionKey = key;
    state.streamingMessageId = stream?.messageId ?? null;
    state.streamingContent = stream?.content ?? '';
    state.thinkingContent = stream?.thinkingContent ?? '';
}

export function runStream(state: Pick<MessageStoreState, 'streamingPartitions'>, runId: string) {
    return state.streamingPartitions.get(`sourceRun:${runId}`) ?? state.streamingPartitions.get(`run:${runId}`);
}

function toolCallKey(partitionKey: string, toolUseId: string): string {
    return partitionKey === ROOT_RUNTIME_PARTITION
        ? toolUseId : `${partitionKey}\u0000${toolUseId}`;
}

function isTerminalToolCall(status: ToolCallState['status']): boolean {
    return status === 'completed' || status === 'error' || status === 'interrupted';
}

export interface MessageStoreState {
    // 状态
    messages: Message[];
    steeringMessageIds: Record<string, string[]>;
    markSteeringMessage: (sessionId: string, uuid: string) => void;
    failAllRunningToolCalls: (errorMessage: string, partitionKey?: string) => void;
    interruptRunningToolCalls: (partitionKey: string, pendingApprovals: ReadonlySet<string>) => void;
    streamingMessageId: string | null;
    streamingContent: string;
    thinkingContent: string;
    conversationPartitionKey: string;
    /** source Run/Task 分区，防止并发 Agent 增量拼成同一条消息。 */
    streamingPartitions: Map<string, StreamingPartitionState>;
    /** 消息到运行时分区的稳定映射，在流结束后仍用于工具归属。 */
    messagePartitionKeys: Map<string, string>;
    activeToolCalls: Map<string, ToolCallState>;
    tokenBudgetState: TokenBudgetState | null;
    tokenWarning: TokenWarningPayload | null;

    // Actions
    addMessage: (msg: Message) => void;
    appendStreamDelta: (delta: string, partitionKey?: string, conversation?: boolean) => void;
    appendThinkingDelta: (delta: string, partitionKey?: string, conversation?: boolean) => void;
    startToolCall: (toolUseId: string, toolName: string, input: unknown, partitionKey?: string, conversation?: boolean) => void;
    updateToolCallInput: (toolUseId: string, input: unknown, partitionKey?: string) => void;
    updateToolCallProgress: (toolUseId: string, progress: string, partitionKey?: string) => void;
    completeToolCall: (toolUseId: string, result: ToolResult, partitionKey?: string) => void;
    replaceActiveToolCalls: (calls: RecoveredToolCall[]) => void;
    restoreSessionSnapshot: (messages: Message[], calls: RecoveredToolCall[], activeRunId?: string | null) => void;
    reconcileCommittedRun: (replaceAfterMessageId: string | null, messages: Message[]) => boolean;
    finalizeAssistantSegment: (messageOrPartition?: Extract<Message, {type:'assistant'}> | string, partitionKey?: string, conversation?: boolean) => void;
    finalizeStream: (
        usage: Usage,
        partitionKey?: string,
        options?: FinalizeStreamOptions,
    ) => void;
    clearMessages: () => void;
    rewindToMessage: (messageId: string) => void;
    setTokenBudgetState: (state: TokenBudgetState | null) => void;
    clearTokenBudgetState: () => void;
    setTokenWarning: (warning: TokenWarningPayload | null) => void;
    clearTokenWarning: () => void;
}

export const useMessageStore = create<MessageStoreState>()(
    subscribeWithSelector(immer((set) => ({
        messages: [],
        steeringMessageIds: {},
        markSteeringMessage: (sessionId, uuid) => set(d => {
            const ids = d.steeringMessageIds[sessionId] ?? [];
            if (!ids.includes(uuid)) d.steeringMessageIds[sessionId] = [...ids, uuid].slice(-1000);
        }),
        failAllRunningToolCalls: (errorMessage, partitionKey = ROOT_RUNTIME_PARTITION) => set(d => {
            for (const call of d.activeToolCalls.values()) {
                if ((call.runtimePartitionKey ?? ROOT_RUNTIME_PARTITION) !== partitionKey || isTerminalToolCall(call.status) || call.status === 'permission_needed') continue;
                call.status = 'error'; call.error = errorMessage; call.result = {content: errorMessage, isError:true}; call.duration = Math.max(0, Date.now() - call.startTime);
                for (const message of d.messages) {
                    if (message.type !== 'assistant' || (d.messagePartitionKeys.get(message.uuid) ?? ROOT_RUNTIME_PARTITION) !== partitionKey) continue;
                    for (const block of message.content) if (block.type === 'tool_use' && block.toolUseId === call.toolUseId && !block.result) block.result = call.result;
                }
            }
        }),
        interruptRunningToolCalls: (partitionKey, pendingApprovals) => set(d => {
            // The model transport ended without an execution receipt. Keep
            // approvals actionable and never manufacture a tool_result.
            for (const call of d.activeToolCalls.values()) {
                if ((call.runtimePartitionKey ?? ROOT_RUNTIME_PARTITION) !== partitionKey
                    || isTerminalToolCall(call.status) || call.result) continue;
                if (call.status === 'permission_needed' || (call.toolUseId && pendingApprovals.has(call.toolUseId))) {
                    call.status = 'permission_needed';
                } else {
                    call.status = 'interrupted';
                }
            }
            // finalizeStream releases the conversation's partition so sealed
            // messages remain visible. Preserve exact ownership for late results.
            for (const message of d.messages) {
                if (message.type !== 'assistant'
                    || (d.messagePartitionKeys.get(message.uuid) ?? ROOT_RUNTIME_PARTITION) !== partitionKey) continue;
                for (const block of message.content) {
                    if (block.type !== 'tool_use' || block.result || block[UNRESOLVED_TOOL]) continue;
                    const call = d.activeToolCalls.get(toolCallKey(partitionKey, block.toolUseId));
                    if (call?.status === 'interrupted' || call?.status === 'permission_needed') {
                        block[UNRESOLVED_TOOL] = { partitionKey, status: call.status };
                    }
                }
            }
        }),
        streamingMessageId: null,
        streamingContent: '',
        thinkingContent: '',
        conversationPartitionKey: ROOT_RUNTIME_PARTITION,
        streamingPartitions: new Map(),
        messagePartitionKeys: new Map(),
        activeToolCalls: new Map(),
        tokenBudgetState: null,
        tokenWarning: null,

        addMessage: (msg) => set(d => {
            const existing = d.messages.findIndex(item => item.uuid === msg.uuid);
            if (existing >= 0) d.messages[existing] = msg;
            else d.messages.push(msg);
        }),
        appendStreamDelta: (delta, partitionKey = ROOT_RUNTIME_PARTITION, conversation = false) => set(d => {
            let partition = d.streamingPartitions.get(partitionKey);
            if (!partition) {
                const msgId = generateUUID();
                d.messages.push({
                    uuid: msgId,
                    type: 'assistant',
                    content: [{ type: 'text', text: '' }],
                    timestamp: Date.now(),
                } as Message);
                partition = { key: partitionKey, messageId: msgId, content: '', thinkingContent: '' };
                d.streamingPartitions.set(partitionKey, partition);
                d.messagePartitionKeys.set(msgId, partitionKey);
            }
            partition.content += delta;
            if (conversation || partitionKey === d.conversationPartitionKey) projectConversationStream(d, partitionKey);
        }),
        appendThinkingDelta: (delta, partitionKey = ROOT_RUNTIME_PARTITION, conversation = false) => set(d => {
            let partition = d.streamingPartitions.get(partitionKey);
            if (!partition) {
                const msgId = generateUUID();
                d.messages.push({
                    uuid: msgId,
                    type: 'assistant',
                    content: [],
                    timestamp: Date.now(),
                    stopReason: '',
                    usage: { inputTokens: 0, outputTokens: 0, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 },
                } as unknown as Message);
                partition = { key: partitionKey, messageId: msgId, content: '', thinkingContent: '' };
                d.streamingPartitions.set(partitionKey, partition);
                d.messagePartitionKeys.set(msgId, partitionKey);
            }
            partition.thinkingContent += delta;
            if (conversation || partitionKey === d.conversationPartitionKey) projectConversationStream(d, partitionKey);
            const msg = d.messages.find(m => m.uuid === partition?.messageId);
            if (msg && msg.type === 'assistant' && Array.isArray((msg as any).content)) {
                const content = (msg as any).content;
                const thinkingBlock = content.find((b: any) => b.type === 'thinking' && !b.completed);
                if (thinkingBlock) {
                    thinkingBlock.thinking = partition.thinkingContent;
                } else {
                    content.unshift({ type: 'thinking', thinking: partition.thinkingContent, completed: false });
                }
            }
        }),
        startToolCall: (id, name, input, partitionKey = ROOT_RUNTIME_PARTITION, conversation = false) => set(d => {
            const key = toolCallKey(partitionKey, id);
            const existing = d.activeToolCalls.get(key);
            if (existing && isTerminalToolCall(existing.status)) return;
            // Native v4 persists the assistant segment before publishing tool starts.
            // Reuse its block so the next text delta opens a separate answer.
            let hasOwner = false;
            for (const message of d.messages) {
                if (message.type !== 'assistant' || (d.messagePartitionKeys.get(message.uuid) ?? ROOT_RUNTIME_PARTITION) !== partitionKey) continue;
                const block = message.content.find(b => b.type === 'tool_use' && b.toolUseId === id);
                if (block?.type !== 'tool_use') continue;
                if (block.result || existing) return; // Replayed starts must not reset input or progress.
                hasOwner = true;
                break;
            }
            if (!hasOwner && !d.streamingPartitions.has(partitionKey)) {
                const messageId = generateUUID();
                d.messages.push({
                    uuid: messageId,
                    type: 'assistant',
                    content: [],
                    timestamp: Date.now(),
                    stopReason: '',
                    usage: { inputTokens: 0, outputTokens: 0, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 },
                } as Message);
                d.streamingPartitions.set(partitionKey, {
                    key: partitionKey,
                    messageId,
                    content: '',
                    thinkingContent: '',
                });
                d.messagePartitionKeys.set(messageId, partitionKey);
            }
            if (conversation || partitionKey === d.conversationPartitionKey) projectConversationStream(d, partitionKey);
            if (!hasOwner) {
                const message = d.messages.find(m => m.uuid === d.streamingPartitions.get(partitionKey)?.messageId);
                if (message?.type === 'assistant') message.content.push({
                    type: 'tool_use', toolUseId: id, toolName: name,
                    input: input && typeof input === 'object' ? input as Record<string, unknown> : {},
                });
            }
            d.activeToolCalls.set(key, {
                toolUseId: id,
                runtimePartitionKey: partitionKey,
                toolName: name,
                input,
                status: existing?.status ?? 'preparing',
                startTime: existing?.startTime ?? Date.now(),
            });
        }),
        updateToolCallInput: (id, input, partitionKey = ROOT_RUNTIME_PARTITION) => set(d => {
            const key = toolCallKey(partitionKey, id);
            const existing = d.activeToolCalls.get(key);
            // A late input frame cannot reopen a completed invocation.
            if (existing && isTerminalToolCall(existing.status)) return;
            const tc = existing ?? {
                toolUseId: id,
                runtimePartitionKey: partitionKey,
                toolName: 'Tool',
                input: {},
                status: 'preparing' as const,
                startTime: Date.now(),
            };
            tc.input = input;
            for (const message of d.messages) {
                if (message.type !== 'assistant' || (d.messagePartitionKeys.get(message.uuid) ?? ROOT_RUNTIME_PARTITION) !== partitionKey) continue;
                for (const block of message.content) if (block.type === 'tool_use' && block.toolUseId === id) block.input = input && typeof input === 'object' ? input as Record<string, unknown> : {};
            }
            tc.status = 'running';
            tc.startTime = Date.now();
            d.activeToolCalls.set(key, tc);
        }),
        updateToolCallProgress: (id, progress, partitionKey = ROOT_RUNTIME_PARTITION) => set(d => {
            const tc = d.activeToolCalls.get(toolCallKey(partitionKey, id));
            if (tc && !isTerminalToolCall(tc.status)) {
                tc.progress = progress;
                if (!tc.progressHistory) tc.progressHistory = [];
                tc.progressHistory.push(progress);
            }
        }),
        completeToolCall: (id, result, partitionKey = ROOT_RUNTIME_PARTITION) => set(d => {
            const key = toolCallKey(partitionKey, id);
            const existing = d.activeToolCalls.get(key);
            // Tool invocation terminal state is immutable in SQLite; mirror that
            // invariant in the live projection when duplicate/late frames arrive.
            if (existing?.status === 'completed' || existing?.status === 'error') return;
            const tc = existing ?? {
                toolUseId: id,
                runtimePartitionKey: partitionKey,
                toolName: 'Tool',
                input: {},
                status: 'preparing' as const,
                startTime: Date.now(),
            };
            tc.status = result.isError ? 'error' : 'completed';
            tc.result = result;
            for (const message of d.messages) {
                if (message.type !== 'assistant') continue;
                for (const block of message.content) {
                    if (block.type !== 'tool_use' || block.toolUseId !== id || block.result) continue;
                    const owner = block[UNRESOLVED_TOOL]?.partitionKey
                        ?? d.messagePartitionKeys.get(message.uuid) ?? ROOT_RUNTIME_PARTITION;
                    if (owner !== partitionKey) continue;
                    if (!existing && block[UNRESOLVED_TOOL]) {
                        tc.toolName = block.toolName;
                        tc.input = block.input;
                    }
                    delete block[UNRESOLVED_TOOL];
                    block.result = result;
                }
            }
            tc.duration = Date.now() - tc.startTime;
            d.activeToolCalls.set(key, tc);
        }),
        replaceActiveToolCalls: (calls) => set(d => {
            d.activeToolCalls.clear();
            calls.forEach(call => {
                const partitionKey = call.runtimePartitionKey ?? ROOT_RUNTIME_PARTITION;
                d.activeToolCalls.set(toolCallKey(partitionKey, call.toolUseId), {
                toolUseId: call.toolUseId,
                runtimePartitionKey: partitionKey,
                toolName: call.toolName || 'Tool',
                input: call.input ?? {},
                status: call.phase ?? 'running',
                startTime: call.startedAt ?? Date.now(),
                });
            });
        }),
        restoreSessionSnapshot: (messages, calls, activeRunId) => {
            flushStreamingBuffer();
            streamingStore.clear();
            const activePartition = calls[0]?.runtimePartitionKey ?? (activeRunId ? `sourceRun:${activeRunId}` : undefined);
            const { projected, pending, runId } = projectToolHistory(messages, activePartition);
            set(d => {
                d.messages = projected;
                d.streamingPartitions.clear();
                projectConversationStream(d, ROOT_RUNTIME_PARTITION);
                d.messagePartitionKeys.clear();
                d.activeToolCalls.clear();
                // An assistant segment is durable before invocation registration.
                // Bind its pending blocks now, so a post-snapshot start reuses it.
                if (activePartition && runId && belongsToRun(activePartition, runId)) {
                    for (const owner of pending.values()) d.messagePartitionKeys.set(owner.uuid, activePartition);
                    projectConversationStream(d, activePartition);
                }
                const recoveredSegments = new Map<string, Extract<Message, { type: 'assistant' }>>();
                calls.forEach(call => {
                    const partitionKey = call.runtimePartitionKey ?? ROOT_RUNTIME_PARTITION;
                    const key = toolCallKey(partitionKey, call.toolUseId);
                    if (d.activeToolCalls.has(key)) return;
                    // The durable assistant segment may already contain the pending
                    // tool. Preserve its identity instead of adding a second empty reply.
                    const owner = pending.get(call.toolUseId);
                    if (owner && owner.block.toolName === call.toolName && (!runId || belongsToRun(partitionKey, runId))) {
                        d.messagePartitionKeys.set(owner.uuid, partitionKey);
                    } else {
                        // A snapshot may omit the owning segment. Show its tools as
                        // process history, never as the buffer for the next reply.
                        let segment = recoveredSegments.get(partitionKey);
                        if (!segment) {
                            segment = {
                                uuid: generateUUID(), type: 'assistant', content: [],
                                timestamp: Date.now(), stopReason: 'tool_use',
                                usage: { inputTokens: 0, outputTokens: 0, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 },
                            };
                            recoveredSegments.set(partitionKey, segment);
                            d.messages.push(segment);
                            d.messagePartitionKeys.set(segment.uuid, partitionKey);
                        }
                        segment.content.push({
                            type: 'tool_use', toolUseId: call.toolUseId, toolName: call.toolName,
                            input: call.input && typeof call.input === 'object' ? call.input as Record<string, unknown> : {},
                        });
                    }
                    projectConversationStream(d, partitionKey);
                    d.activeToolCalls.set(key, {
                        toolUseId: call.toolUseId,
                        runtimePartitionKey: partitionKey,
                        toolName: call.toolName || 'Tool',
                        input: call.input ?? {},
                        status: call.phase ?? 'running',
                        startTime: call.startedAt ?? Date.now(),
                    });
                });
                d.tokenBudgetState = null;
                d.tokenWarning = null;
            });
        },
        reconcileCommittedRun: (replaceAfterMessageId, messages) => {
            if (messages.length === 0) return false;
            const incomingIds = new Set<string>();
            for (const message of messages) {
                if (!message.uuid || incomingIds.has(message.uuid)) return false;
                incomingIds.add(message.uuid);
            }
            const { projected } = projectToolHistory(messages);
            let reconciled = false;
            set(d => {
                const keepCount = replaceAfterMessageId === null
                    ? 0
                    : d.messages.findIndex(message => message.uuid === replaceAfterMessageId) + 1;
                if (replaceAfterMessageId !== null && keepCount === 0) return;
                for (let i = 0; i < keepCount; i++) {
                    if (incomingIds.has(d.messages[i].uuid)) return;
                }
                // A canonical completion may repeat a sealed tool_use without
                // its receipt. Preserve only the matching UI marker, never live
                // text or a result the server omitted. A receipt always wins.
                const previous = new Map(d.messages.map(message => [message.uuid, message]));
                const replacement = projected.map(message => {
                    const saved = previous.get(message.uuid);
                    if (message.type !== 'assistant' || saved?.type !== 'assistant') return message;
                    const content = message.content.map(block => {
                        if (block.type !== 'tool_use' || block.result) return block;
                        const old = saved.content.find(item =>
                            item.type === 'tool_use' && item.toolUseId === block.toolUseId && item.toolName === block.toolName);
                        return old?.type === 'tool_use' && old[UNRESOLVED_TOOL]
                            ? { ...block, [UNRESOLVED_TOOL]: old[UNRESOLVED_TOOL] } : block;
                    });
                    return { ...message, content };
                });
                d.messages.splice(keepCount, d.messages.length - keepCount, ...replacement);
                d.streamingPartitions.clear();
                projectConversationStream(d, ROOT_RUNTIME_PARTITION);
                d.messagePartitionKeys.clear();
                d.activeToolCalls.clear();
                d.tokenBudgetState = null;
                d.tokenWarning = null;
                reconciled = true;
            });
            if (reconciled) {
                flushStreamingBuffer();
                streamingStore.clear();
            }
            return reconciled;
        },
        finalizeAssistantSegment: (messageOrPartition, explicitPartition, conversation = false) => set(d => {
            const authoritative = typeof messageOrPartition === 'object' ? messageOrPartition : undefined;
            const partitionKey = typeof messageOrPartition === 'string' ? messageOrPartition : explicitPartition ?? ROOT_RUNTIME_PARTITION;
            const partition = d.streamingPartitions.get(partitionKey);
            if (authoritative) {
                const existing = d.messages.findIndex(m => m.uuid === authoritative.uuid);
                const previous = existing >= 0 ? d.messages[existing] : undefined;
                const merged = { ...authoritative, content: authoritative.content.map(block => {
                    if (block.type !== 'tool_use') return block;
                    const saved = previous?.type === 'assistant'
                        ? previous.content.find(item => item.type === 'tool_use' && item.toolUseId === block.toolUseId) : undefined;
                    const result = block.result
                        ?? d.activeToolCalls.get(toolCallKey(partitionKey, block.toolUseId))?.result
                        ?? (saved?.type === 'tool_use' ? saved.result : undefined);
                    if (!result && saved?.type === 'tool_use' && saved[UNRESOLVED_TOOL]) {
                        return { ...block, [UNRESOLVED_TOOL]: saved[UNRESOLVED_TOOL] };
                    }
                    return { ...block, result };
                }) };
                if (existing >= 0) { d.messages[existing] = merged; return; }
                const provisional = d.messages.findIndex(m => m.uuid === partition?.messageId);
                if (provisional >= 0) d.messages[provisional] = merged; else d.messages.push(merged);
                if (partition) d.messagePartitionKeys.delete(partition.messageId);
                d.messagePartitionKeys.set(authoritative.uuid, partitionKey);
                d.streamingPartitions.delete(partitionKey);
                if (partitionKey === ROOT_RUNTIME_PARTITION) { flushStreamingBuffer(); streamingStore.clear(); }
                if (partitionKey === d.conversationPartitionKey || (conversation && !d.streamingMessageId)) {
                    projectConversationStream(d, partitionKey);
                }
                return;
            }
            if (!partition) return;
            const externalContent = partitionKey === ROOT_RUNTIME_PARTITION
                ? (flushStreamingBuffer(), streamingStore.clear()) : '';
            const combinedContent = partition.content + externalContent;
            if (partition.messageId) {
                const msg = d.messages.find(m => m.uuid === partition.messageId);
                if (msg && msg.type === 'assistant') {
                    const content: any[] = [];
                    if (partition.thinkingContent) {
                        content.push({ type: 'thinking' as const, thinking: partition.thinkingContent, completed: true });
                    }
                    if (combinedContent) {
                        content.push({ type: 'text' as const, text: combinedContent });
                    }
                    content.push(...msg.content.filter(block => block.type !== 'text' && block.type !== 'thinking'));
                    (msg as { content: unknown }).content = content;
                }
            }
            d.streamingPartitions.delete(partitionKey);
            if (partitionKey === d.conversationPartitionKey) projectConversationStream(d, partitionKey);
        }),
        finalizeStream: (
            _usage,
            partitionKey = ROOT_RUNTIME_PARTITION,
            options,
        ) => set(d => {
            const partition = d.streamingPartitions.get(partitionKey);
            if (partition) {
                const externalContent = partitionKey === ROOT_RUNTIME_PARTITION
                    ? (flushStreamingBuffer(), streamingStore.clear()) : '';
                const combinedContent = partition.content + externalContent;
                if (partition.messageId) {
                    const msg = d.messages.find(m => m.uuid === partition.messageId);
                    if (msg && 'content' in msg && msg.type === 'assistant') {
                        const content: any[] = [];
                        if (partition.thinkingContent) {
                            content.push({ type: 'thinking' as const, thinking: partition.thinkingContent, completed: true });
                        }
                        // 文本内容
                        if (combinedContent) {
                            content.push({ type: 'text' as const, text: combinedContent });
                        }
                        content.push(...msg.content.filter(block => block.type !== 'text' && block.type !== 'thinking'));
                    (msg as { content: unknown }).content = content;
                    }
                }
                d.streamingPartitions.delete(partitionKey);
            }

            if (options?.closeActiveTools) {
                const terminalMessage = options.orphanedToolMessage
                    ?? 'Agent ended before this tool reported a terminal result.';
                d.activeToolCalls.forEach(toolCall => {
                    const callPartition = toolCall.runtimePartitionKey
                        ?? ROOT_RUNTIME_PARTITION;
                    if (callPartition !== partitionKey || isTerminalToolCall(toolCall.status)) {
                        return;
                    }
                    toolCall.status = 'error';
                    toolCall.result = {
                        content: terminalMessage,
                        isError: true,
                        metadata: { reason: 'agent_partition_terminal' },
                    };
                    toolCall.duration = Math.max(0, Date.now() - toolCall.startTime);
                });
            }

            if (partitionKey === d.conversationPartitionKey) {
                if (options?.endConversationRun && partitionKey !== ROOT_RUNTIME_PARTITION) {
                    for (const [id, owner] of d.messagePartitionKeys) {
                        if (owner === partitionKey) d.messagePartitionKeys.delete(id);
                    }
                    projectConversationStream(d, ROOT_RUNTIME_PARTITION);
                } else projectConversationStream(d, partitionKey);
            }
        }),
        clearMessages: () => {
            flushStreamingBuffer();
            streamingStore.clear();
            set(d => {
                d.messages = [];
                d.streamingPartitions.clear();
                projectConversationStream(d, ROOT_RUNTIME_PARTITION);
                d.messagePartitionKeys.clear();
                d.activeToolCalls.clear();
                d.tokenBudgetState = null;
                d.tokenWarning = null;
            });
        },
        rewindToMessage: (messageId) => set(d => {
            const idx = d.messages.findIndex(m => m.uuid === messageId);
            if (idx >= 0) d.messages.splice(idx + 1);
        }),
        setTokenBudgetState: (state) => set(d => { d.tokenBudgetState = state; }),
        clearTokenBudgetState: () => set(d => { d.tokenBudgetState = null; }),
        setTokenWarning: (warning) => set((draft) => { draft.tokenWarning = warning; }),
        clearTokenWarning: () => set((draft) => { draft.tokenWarning = null; }),
    })))
);
