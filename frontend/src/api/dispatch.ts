import { usePromptDraftStore } from '@/store/promptDraftStore';
import { useDialogStore } from '@/store/dialogStore';
import { useExecutionPreferencesStore } from '@/store/executionPreferencesStore';
import { useEditorPreferencesStore } from '@/store/editorPreferencesStore';
import { openCommandPanel } from './commandPanels';
/**
 * WebSocket 消息分发器 — 覆盖全部 40 种 Server→Client 消息类型
 * SPEC: §8.5.3 dispatch 函数
 *
 * 按 type 字段分发到对应 Zustand Store，
 * 跨 Store 消息通过私有 handle* 方法协调。
 */

import { isPermissionMode, WS_PROTOCOL_VERSION } from '@/types';
import type { Message, MessageCompletePayload, ServerMessage, ServerMessagePayload, RuntimeServerEnvelope, PermissionRequest, TokenWarningPayload, ToolPermissionDeniedPayload, InteractionUpdatedPayload, InteractionTerminalPayload, RuntimeEventContext, RuntimeRunSnapshot, RuntimeTaskSnapshot, TaskDependencySnapshot, TaskState, Usage, PricingStatus } from '@/types';
import { activityKey, type ActivityData } from '@/types/apos';
import { belongsToRun, useMessageStore } from '@/store/messageStore';
import { useActivityStore } from '@/store/activityStore';
import { useSessionStore } from '@/store/sessionStore';
import { usePermissionStore } from '@/store/permissionStore';
import { useCostStore } from '@/store/costStore';
import { useTaskStore } from '@/store/taskStore';
import { useAppUiStore } from '@/store/appUiStore';
import { useBridgeStore } from '@/store/bridgeStore';
import { useNotificationStore } from '@/store/notificationStore';
import { useInboxStore } from '@/store/inboxStore';
import { useMcpStore } from '@/store/mcpStore';
import { useSwarmStore } from '@/store/swarmStore';
import { usePlanStore, type PlanStep } from '@/store/planStore';
import { useCoordinatorStore } from '@/store/coordinatorStore';
import { useInsightStore } from '@/store/insightStore';
import { useAnomalyStore } from '@/store/anomalyStore';
import { useJourneyVerifyStore } from '@/store/journeyVerifyStore';
import { useEvidenceStore } from '@/store/evidenceStore';
import { useRunStore } from '@/store/runStore';
import { useToolPresentationStore } from '@/store/toolPresentationStore';
import { anomalyEngine } from '@/services/AnomalyDetectionEngine';
import { mapRunChecksResponseToRiskAssessment } from '@/utils/aposAdapters';
import { generateUUID } from '@/utils/uuid';

/** 序列号校验器 — 检测乱序/丢失消息 */
let lastSeqTs = 0;
const seenEventIds = new Set<string>();
const seenEventOrder: string[] = [];
const MAX_SEEN_EVENT_IDS = 20_000;
const durableEventHighWaterBySession = new Map<string, number>();
// Unlike the reconnect cursor, this is fixed for the lifetime of a binding.
// A live event may arrive ahead of another event from the same Run.
let boundSnapshotThrough = 0;
const snapshotConversationTypes = new Set([
    'task_boundary', 'system_message', 'assistant_segment_complete',
    'stream_delta', 'thinking_delta', 'tool_use_start', 'tool_use_input',
    'tool_use_progress', 'tool_result', 'message_complete', 'cost_update',
    'run_input_applied', 'error',
]);
const completedCancellationRuns = new Set<string>();
function cancellationKey(sessionId: string, runId: string): string { return `${sessionId}:${runId}`; }
function completeCancellationNotice(sessionId: string, runId: string): void {
    completedCancellationRuns.add(cancellationKey(sessionId, runId));
    if (completedCancellationRuns.size > 1000) completedCancellationRuns.delete(completedCancellationRuns.values().next().value!);
    useNotificationStore.getState().forgetCancellationNotice(sessionId, runId);
}

/** source Run 是并发投影的最小隔离单元，其次才回退到 source Task/root Run。 */
export function runtimePartitionKey(context: RuntimeEventContext): string {
    if (context.sourceRunId) return `sourceRun:${context.sourceRunId}`;
    if (context.sourceTaskId) return `sourceTask:${context.sourceTaskId}`;
    if (context.runId) return `run:${context.runId}`;
    if (context.taskId) return `task:${context.taskId}`;
    if (context.sessionId) return `session:${context.sessionId}`;
    return 'root';
}

const EMPTY_USAGE: Usage = {
    inputTokens: 0,
    outputTokens: 0,
    cacheReadInputTokens: 0,
    cacheCreationInputTokens: 0,
};

function finalizeAgentRuntimePartition(
    context: RuntimeEventContext,
    terminalMessage: string,
): void {
    // agent_* is a child lifecycle event. Refuse to interpret an entirely
    // unattributed control frame as the root partition: doing so could close
    // unrelated root tools.
    if (!context.sourceRunId && !context.sourceTaskId && !context.runId && !context.taskId) {
        console.error('[Protocol] Agent terminal event has no runtime attribution');
        return;
    }
    useMessageStore.getState().finalizeStream(
        EMPTY_USAGE,
        runtimePartitionKey(context),
        { closeActiveTools: true, orphanedToolMessage: terminalMessage },
    );
}

function isRootRuntimeEvent(context: RuntimeEventContext): boolean {
    if (context.sourceRunId) return context.sourceRunId === context.runId;
    if (context.sourceTaskId) return context.sourceTaskId === context.taskId;
    return true;
}

/** A delayed completion or error can only close its own conversation stream. */
function conversationTerminalPartition(context: RuntimeEventContext): string | null {
    const owner = useMessageStore.getState().conversationPartitionKey;
    if (context.runId && (owner.startsWith('run:') || owner.startsWith('sourceRun:'))) {
        return belongsToRun(owner, context.runId) ? owner : null;
    }
    return runtimePartitionKey(context);
}

function acceptV4Event(data: Partial<ServerMessage>): boolean {
    const context = data.eventContext;
    const completeContext = context !== undefined
        && ['sessionId', 'taskId', 'runId', 'sourceTaskId', 'sourceRunId', 'toolUseId']
            .every(field => Object.prototype.hasOwnProperty.call(context, field));
    if (!completeContext || context.protocolVersion !== WS_PROTOCOL_VERSION || !context.eventId) {
        console.error('[Protocol] Dropped non-v4 event', {
            type: data.type,
            protocolVersion: context?.protocolVersion,
            eventId: context?.eventId,
        });
        return false;
    }
    const payloadToolUseId = 'toolUseId' in data && typeof data.toolUseId === 'string'
        ? data.toolUseId : null;
    if (payloadToolUseId !== null && context.toolUseId !== payloadToolUseId) {
        console.error('[Protocol] Dropped tool event with inconsistent attribution', {
            type: data.type,
            payloadToolUseId,
            contextToolUseId: context.toolUseId,
        });
        return false;
    }
    // Traffic can race the bind response and be buffered locally before the
    // server drains its pending queue. Controls and interaction ACKs are separate.
    if (boundSnapshotThrough > 0 && context.sessionId === boundSessionId && context.runId
            && data.type && snapshotConversationTypes.has(data.type)
            && !(data.type === 'error' && data.requestId)
            && /^[1-9]\d*$/.test(context.eventId) && Number(context.eventId) <= boundSnapshotThrough) return false;
    if (seenEventIds.has(context.eventId)) return false;
    seenEventIds.add(context.eventId);
    seenEventOrder.push(context.eventId);
    if (seenEventOrder.length > MAX_SEEN_EVENT_IDS) {
        const evicted = seenEventOrder.shift();
        if (evicted) seenEventIds.delete(evicted);
    }
    if (context.sessionId && /^\d+$/.test(context.eventId)) {
        const eventId = Number(context.eventId);
        if (Number.isSafeInteger(eventId)) {
            durableEventHighWaterBySession.set(
                context.sessionId,
                Math.max(durableEventHighWaterBySession.get(context.sessionId) ?? 0, eventId),
            );
        }
    }
    return true;
}

type BindPublisher = (payload: { sessionId: string; protocolVersion: number; bindRequestId: string; bindingEpoch: number; afterEventId?: number }) => void | boolean;

interface PendingBind {
    publish: BindPublisher;
    deadline: number;
    rebinds: number;
    sessionId: string;
    newSessionDraftId?: string;
    isCurrent?: () => boolean;
    bindingEpoch: number;
    resolve: (restored: boolean) => void;
    timer: ReturnType<typeof setTimeout>;
    queued: RawServerMessage[];
}
const pendingBinds = new Map<string, PendingBind>();
let activeRecoveryId: string | null = null;
let nextBindingEpoch = 0;
let boundBindingEpoch = 0;
let boundBindRequestId: string | null = null;

interface PendingInteractionAck {
    sessionId: string;
    deliveryGeneration: number;
    correlationKey?: string;
}

/**
 * 尚未被服务端确认的交互送达 ACK。
 *
 * ACK 只表示权限弹窗已经进入前端 Store，不代表用户允许操作。断线时保留最新
 * deliveryGeneration，待服务端重投或 Session 恢复后再次发送，避免一次 publish
 * 失败直接把交互变成 UNDELIVERABLE。
 */
const pendingInteractionAcks = new Map<string, PendingInteractionAck>();

/** 恢复状态下仍需立即处理的关键消息类型（时间敏感，不可延迟或丢弃） */
const RECOVERY_BYPASS_TYPES: ReadonlySet<string> = new Set([
    'session_restored', 'protocol_error',
    'interaction_created', 'interaction_updated', 'interaction_terminal',
    'permission_request', 'permission_mode_changed'
]);

/** 已绑定的会话 ID — 跟踪当前 WS 连接已绑定的 sessionId，避免重复发送 bind-session */
let boundSessionId: string | null = null;
const bindingListeners = new Set<() => void>();
const notifySessionBinding = () => bindingListeners.forEach(listener => listener());
export const subscribeSessionBinding = (listener: () => void) => { bindingListeners.add(listener); return () => { bindingListeners.delete(listener); }; };
export const isSessionBindingReady = (sessionId: string) => isSessionBound(sessionId) && !activeRecoveryId;

interface InteractionView {
    protocolVersion: number;
    interactionId: string;
    correlationKey: string;
    sessionId: string;
    runId: string;
    interactionType: 'permission' | 'elicitation' | 'plan_approval';
    status: string;
    prompt: Record<string, unknown>;
    allowedDecisions: string[];
    scopeOptions: Array<'run' | 'session' | 'workspace'>;
    response?: unknown;
    source?: string;
    childSessionId?: string;
    actorRunId?: string;
    actorType?: string;
    deliveryGeneration: number;
    decisionDeadlineAt?: string | number;
    deliveryWindowEndsAt: string | number;
    version: number;
    serverNow: number;
    operationHash?: string;
    options?: PermissionOption[];
}

interface PermissionOption {
    optionId: string;
    decision: 'allow' | 'deny';
    scope: 'once' | 'run' | 'session' | 'workspace';
}

function clientDeadline(deadline: string | number | undefined, serverNow?: number): number | undefined {
    if (deadline === undefined || deadline === null) return undefined;
    const parsed = typeof deadline === 'number' ? deadline : Date.parse(deadline);
    if (!Number.isFinite(parsed)) return undefined;
    return Date.now() + Math.max(0, parsed - (serverNow ?? Date.now()));
}

function handleInteractionCreated(interaction: InteractionView): void {
    const expectedProtocol = interaction.interactionType === 'permission' ? 3 : 2;
    if (interaction.protocolVersion !== expectedProtocol || interaction.status !== 'pending') {
        console.warn('[WS] interaction_created dropped:', {
            interactionId: interaction.interactionId,
            status: interaction.status,
            reason: interaction.protocolVersion !== expectedProtocol
                ? `protocolVersion=${interaction.protocolVersion}, expected=${expectedProtocol}`
                : 'status is not pending',
        });
        return;
    }
    const prompt = interaction.prompt ?? {};
    const deadline = clientDeadline(interaction.decisionDeadlineAt, interaction.serverNow);
    if (interaction.interactionType === 'permission') {
        handlePermissionRequest({
            interactionId: interaction.interactionId,
            version: interaction.version,
            deliveryGeneration: interaction.deliveryGeneration,
            toolUseId: String(prompt.toolUseId ?? interaction.correlationKey),
            toolName: String(prompt.toolName ?? 'unknown'),
            input: { command: String(prompt.inputSummary ?? '') },
            riskLevel: prompt.riskLevel === 'low' || prompt.riskLevel === 'high'
                ? prompt.riskLevel : 'medium',
            reason: String(prompt.reason ?? ''),
            source: interaction.source,
            childSessionId: interaction.childSessionId,
            actorRunId: interaction.actorRunId,
            actorType: interaction.actorType,
            scopeOptions: interaction.scopeOptions,
            rememberScopeDescription: typeof prompt.rememberScopeDescription === 'string'
                ? prompt.rememberScopeDescription : undefined,
            operationHash: interaction.operationHash,
            options: interaction.options,
            decisionDeadlineAt: deadline,
        }, interaction.sessionId);
    } else if (interaction.interactionType === 'elicitation') {
        useAppUiStore.getState().showElicitationDialog({
            interactionId: interaction.interactionId,
            version: interaction.version,
            requestId: interaction.interactionId,
            question: String(prompt.question ?? ''),
            options: prompt.options ?? [],
            multiSelect: prompt.multiSelect === true,
            decisionDeadlineAt: deadline,
        });
        queueInteractionAck(interaction.sessionId, interaction.interactionId,
            interaction.deliveryGeneration);
    }
}

/** 标记会话已绑定 */
export function markSessionBound(sessionId: string): void {
    if (boundSessionId !== sessionId) boundSnapshotThrough = 0;
    boundSessionId = sessionId;
    notifySessionBinding();
    // 切换 Session 后不保留其他 Session 的前端 ACK；再次进入时由服务端 pending
    // 权威数据重放，避免终态消息未送达时在浏览器进程内长期积累陈旧条目。
    for (const [interactionId, pending] of pendingInteractionAcks) {
        if (pending.sessionId !== sessionId) pendingInteractionAcks.delete(interactionId);
    }
    // 连接恢复后先尝试补发内存中保留的 ACK；若服务端已生成新代次，随后重放的
    // interaction_created 会覆盖旧代次并再次发送。
    void flushPendingInteractionAcks(sessionId);
}

/** 检查会话是否已绑定 */
export function isSessionBound(sessionId: string): boolean {
    return boundSessionId === sessionId;
}

/** 重置绑定状态 — WS 重连时调用，确保下次发消息时重新发送 bind-session */
export function resetBoundSession(): void {
    useEvidenceStore.getState().reset();
    cancelInteractionRefresh();
    if (activeRecoveryId) finishBind(activeRecoveryId, false, false);
    usePermissionStore.getState().clearModeChange();
    boundSessionId = null;
    boundSnapshotThrough = 0;
    notifySessionBinding();
    boundBindingEpoch = 0;
    boundBindRequestId = null;
}

function queueInteractionAck(sessionId: string | null, interactionId?: string,
        deliveryGeneration?: number, correlationKey?: string): void {
    if (!sessionId || !interactionId || !deliveryGeneration || deliveryGeneration < 1) return;
    const current = pendingInteractionAcks.get(interactionId);
    if (current && current.deliveryGeneration > deliveryGeneration) return;
    pendingInteractionAcks.set(interactionId, { sessionId, deliveryGeneration, correlationKey });
    void flushPendingInteractionAcks(sessionId);
}

/** 仅向当前权威绑定的 Session 重发 ACK；发送失败时保留，等待重投/重连恢复。 */
async function flushPendingInteractionAcks(sessionId: string): Promise<void> {
    const { sendToServer } = await import('./stompClient');
    if (boundSessionId !== sessionId || useSessionStore.getState().sessionId !== sessionId) {
        console.debug('[WS] flushPendingInteractionAcks guarded:', {
            reason: boundSessionId !== sessionId
                ? `session not bound (bound=${boundSessionId})`
                : 'active session mismatch',
            sessionId,
            pendingAckCount: pendingInteractionAcks.size,
        });
        return;
    }
    for (const [interactionId, pending] of pendingInteractionAcks) {
        if (pending.sessionId !== sessionId) continue;
        // dynamic import 期间可能收到更新一代的重投，旧代次绝不能覆盖新代次。
        if (pendingInteractionAcks.get(interactionId) !== pending) continue;
        sendToServer('/app/interaction-received', {
            interactionId,
            deliveryGeneration: pending.deliveryGeneration,
            ...(pending.correlationKey ? { correlationKey: pending.correlationKey } : {}),
        });
    }
}

/**
 * 等待 session_restored 事件处理完成。
 * 用于 bind-session 后确保 session_restored 已处理完毕再添加用户消息，
 * 避免 clearMessages() 清掉刚添加的用户消息。
 * @param timeoutMs 最大等待时间，默认 5s（包含 Run event 缺口补齐）
 * @return true 表示已收到并处理完服务端 session_restored；false 表示绑定未确认
 */
export function bindSessionAndWait(
    sessionId: string,
    publish: BindPublisher,
    timeoutMs = 5000,
    options: { newSessionDraftId?: string; isCurrent?: () => boolean } = {},
): Promise<boolean> {
    cancelInteractionRefresh();
    if (activeRecoveryId) finishBind(activeRecoveryId, false, false);
    return new Promise(resolve => {
        startBindAttempt({
            sessionId, publish, deadline: Date.now() + timeoutMs, rebinds: 0,
            newSessionDraftId: options.newSessionDraftId, isCurrent: options.isCurrent,
            bindingEpoch: 0, resolve,
            timer: undefined as unknown as ReturnType<typeof setTimeout>, queued: [],
        });
    });
}

function bindingFailed(): void {
    useNotificationStore.getState().addNotification({ key: 'session-sync-failed', level: 'error',
        message: '会话同步失败，请重新选择会话以获取最新状态。原执行不会重新提交。', timeout: 0 });
}

/** Retry only transport binding; preserve the original activation, draft identity and deadline. */
function startBindAttempt(pending: PendingBind): void {
    const bindRequestId = crypto.randomUUID();
    pending.bindingEpoch = ++nextBindingEpoch;
    pending.timer = setTimeout(() => {
        if (pending.rebinds) bindingFailed();
        finishBind(bindRequestId, false, false);
    }, Math.max(0, pending.deadline - Date.now()));
    pendingBinds.set(bindRequestId, pending);
    activeRecoveryId = bindRequestId;
    notifySessionBinding();
    try {
        const published = pending.publish({ sessionId: pending.sessionId, protocolVersion: WS_PROTOCOL_VERSION,
            bindRequestId, bindingEpoch: pending.bindingEpoch,
            ...(durableEventHighWaterBySession.get(pending.sessionId)
                ? { afterEventId: durableEventHighWaterBySession.get(pending.sessionId) } : {}),
        });
        if (published === false) {
            if (pending.rebinds) bindingFailed();
            finishBind(bindRequestId, false, false);
        }
    } catch (error) {
        console.error('[WS] Failed to publish Session bind:', error);
        if (pending.rebinds) bindingFailed();
        finishBind(bindRequestId, false, false);
    }
}

function rebindOverflow(bindRequestId: string, pending: PendingBind): void {
    if (pending.rebinds || pending.deadline <= Date.now() || (pending.isCurrent && !pending.isCurrent())) {
        bindingFailed();
        finishBind(bindRequestId, false, false);
        boundSessionId = null;
        return;
    }
    clearTimeout(pending.timer);
    pendingBinds.delete(bindRequestId);
    pending.queued = [];
    pending.rebinds += 1;
    startBindAttempt(pending);
}

function finishBind(bindRequestId: string, restored: boolean, replayQueued: boolean): void {
    const pending = pendingBinds.get(bindRequestId);
    if (!pending) return;
    clearTimeout(pending.timer);
    pendingBinds.delete(bindRequestId);
    if (!restored && pending.rebinds) boundSessionId = null;
    if (activeRecoveryId === bindRequestId) activeRecoveryId = null;
    notifySessionBinding();
    pending.resolve(restored);
    if (replayQueued) pending.queued.forEach(message => dispatch(message));
}

/**
 * dispatch — 按 type 字段分发 Server→Client 消息到对应 Store。
 * @param data 原始 JSON body (WsMessage 格式: { type, ts, ...payload })
 */
type RawServerMessage = ServerMessagePayload & Partial<RuntimeServerEnvelope>;

export function dispatch(data: RawServerMessage): void {
    const routed = data as RawServerMessage;
    const pending = activeRecoveryId ? pendingBinds.get(activeRecoveryId) : undefined;
    const routedSessionId = routed.eventContext?.sessionId ?? routed._sessionId;
    const expectedSessionId = pending?.sessionId ?? boundSessionId;
    const expectedEpoch = pending?.bindingEpoch ?? boundBindingEpoch;
    // Apply the ownership fence before bypass handling or event-id/cursor bookkeeping.
    if (routedSessionId && (routedSessionId !== expectedSessionId
            || (routed._bindingEpoch !== undefined && routed._bindingEpoch !== expectedEpoch))) return;
    if (pending && !RECOVERY_BYPASS_TYPES.has(data.type)) {
        if (pending.queued.length >= 5000) rebindOverflow(activeRecoveryId!, pending);
        else pending.queued.push(data);
        return;
    }
    // Reject a mismatched notification before touching the replay cursor.
    if (data.type === 'verify_attention') {
        const context = data.eventContext;
        if (!context?.sessionId || context.sessionId !== data.sessionId
            || data.sessionId !== useSessionStore.getState().sessionId
            || data.sessionId !== boundSessionId || (data._sessionId && data._sessionId !== data.sessionId)
            || typeof context.runId !== 'string' || !context.runId || context.runId !== context.sourceRunId
            || typeof context.taskId !== 'string' || !context.taskId || context.sourceTaskId !== context.taskId
            || typeof data.bundleId !== 'string' || !data.bundleId.trim() || data.bundleId === '.' || data.bundleId === '..'
            || data.verdict !== 'failed' || data.requiresApproval !== true
            || typeof data.timestamp !== 'string' || !Number.isFinite(Date.parse(data.timestamp))) return;
    }
    if (!acceptV4Event(data)) return;
    if (interactionRefresh && ['interaction_created', 'interaction_updated', 'interaction_terminal', 'permission_request'].includes(data.type)
            && 'interactionId' in data && typeof data.interactionId === 'string') {
        interactionRefresh.touched.add(data.interactionId);
    }
    // 序列号/时间戳校验
    if (data.ts) {
        if (data.ts < lastSeqTs) {
            console.warn(`[WS] Out-of-order message: ts=${data.ts} < lastTs=${lastSeqTs}, type=${data.type}`);
        }
        lastSeqTs = data.ts;
    }

    const handler = handlers[data.type];
    if (handler) {
        handler(data as any);
    } else {
        console.warn(`[WS] Unknown message type: ${data.type}`);
    }
}

/** 重置序列号 (断线重连时调用) */
export function resetSequence(): void {
    lastSeqTs = 0;
}

// ==================== 事件分发表 — 覆盖全部 25 种消息 ====================

const handlers: Record<string, (data: any) => void> = {
    'assistant_segment_complete': d => {
        if (!isRootRuntimeEvent(d.eventContext)) return;
        const message = d.message ?? {
            type: 'assistant', uuid: d.messageId, timestamp: d.ts,
            content: d.content, usage: d.usage ?? EMPTY_USAGE, stopReason: d.stopReason ?? '',
        };
        if (message.type !== 'assistant' || !message.uuid || !Array.isArray(message.content)) return;
        useMessageStore.getState().finalizeAssistantSegment(message, runtimePartitionKey(d.eventContext), true);
    },
    'system_message': d => {
        if (!isRootRuntimeEvent(d.eventContext) || d.message?.type !== 'system' || !d.message.uuid || typeof d.message.content !== 'string') return;
        useMessageStore.getState().addMessage(d.message);
    },
    'task_boundary': d => {
        if (!isRootRuntimeEvent(d.eventContext)) return;
        useMessageStore.getState().addMessage({
            type: 'system', subtype: 'task_boundary', content: '', timestamp: d.ts,
            uuid: d.message_id ?? d.messageId ?? d.eventContext.eventId,
            metadata: {
                runId: d.eventContext.runId, task_id: d.task_id ?? d.taskId,
                title: d.title, seq: d.seq, turn_index: d.turn_index ?? d.turnIndex,
            },
        });
    },
    'protocol_error': (d: { code: string; supportedVersion: number; bindRequestId?: string; bindingEpoch?: number }) => {
        const pending = d.bindRequestId
            ? pendingBinds.get(d.bindRequestId)
            : undefined;
        // Ignore a late failure from a timed-out or superseded bind. Its
        // generation is no longer authoritative and must not disturb the
        // current Session or surface a misleading notification.
        if (d.bindRequestId && !pending) return;
        const failedSessionId = pending?.sessionId;
        if (d.bindRequestId) finishBind(d.bindRequestId, false, false);
        const didClearSession = d.code === 'SESSION_NOT_FOUND'
                && failedSessionId
                && useSessionStore.getState().sessionId === failedSessionId;
        if (didClearSession) {
            void useSessionStore.getState().resumeSession('');
        }
        useNotificationStore.getState().addNotification({
            key: 'protocol-error', level: 'error',
            message: d.code === 'UPGRADE_REQUIRED'
                ? `客户端协议版本不兼容（服务端需要 v${d.supportedVersion}），请刷新页面`
                : d.code === 'SESSION_NOT_FOUND'
                    ? didClearSession
                        ? '原会话已不存在，已清除本地恢复状态'
                        : '请求恢复的会话已不存在，当前会话未受影响'
                : '实时连接协议错误',
            timeout: 0,
        });
    },
    'interaction_created': (d: InteractionView) => handleInteractionCreated(d),
    // === messageStore (5 种) ===
    'stream_delta':       (d) => {
        if (!isRootRuntimeEvent(d.eventContext)) return;
        useMessageStore.getState().appendStreamDelta(
            d.delta, runtimePartitionKey(d.eventContext), true);
    },
    'thinking_delta':     (d) => {
        if (!isRootRuntimeEvent(d.eventContext)) return;
        useMessageStore.getState().appendThinkingDelta(
            d.delta, runtimePartitionKey(d.eventContext), true);
    },
    'tool_use_start':     (d) => {
        if (!isRootRuntimeEvent(d.eventContext)) return;
        useMessageStore.getState().startToolCall(
            d.toolUseId, d.toolName, d.input, runtimePartitionKey(d.eventContext), true);
    },
    'tool_use_input':     (d) => {
        if (!isRootRuntimeEvent(d.eventContext)) return;
        useMessageStore.getState().updateToolCallInput(
            d.toolUseId, d.input, runtimePartitionKey(d.eventContext));
    },
    'tool_use_progress':  (d) => {
        if (!isRootRuntimeEvent(d.eventContext)) return;
        useMessageStore.getState().updateToolCallProgress(
            d.toolUseId, d.progress, runtimePartitionKey(d.eventContext));
    },
    'tool_result':        (d) => {
        if (!isRootRuntimeEvent(d.eventContext)) return;
        let result = d.result ?? { content: d.content ?? '', isError: d.isError ?? false };
        const presentation = result.metadata?.hookPresentation;
        if (presentation && typeof presentation === 'object' && !Array.isArray(presentation)
                && 'text' in presentation && typeof presentation.text === 'string'
                && d.eventContext.sessionId && d.eventContext.runId
                && useSessionStore.getState().sessionId === d.eventContext.sessionId) {
            useToolPresentationStore.getState().record(d.eventContext.sessionId, d.eventContext.runId, d.toolUseId, presentation.text);
        }
        if (result.metadata && 'hookPresentation' in result.metadata) {
            const metadata = { ...result.metadata };
            delete metadata.hookPresentation;
            result = { ...result, metadata };
        }
        useMessageStore.getState().completeToolCall(
            d.toolUseId,
            result,
            runtimePartitionKey(d.eventContext),
        );
    },

    'run_input_queued':   (d: { requestId: string }) => {
        const key = `run-input-${d.requestId}`;
        useNotificationStore.getState().removeNotification(key);
        useNotificationStore.getState().addNotification({
            key,
            level: 'info',
            message: '指令已排队，将在当前操作完成后应用',
            timeout: 8000,
        });
    },
    'run_input_applied':  (d: {
        eventContext: RuntimeEventContext;
        requestId: string;
        text: string;
        appliedAt: number;
    }) => {
        if (!isRootRuntimeEvent(d.eventContext)) return;
        const key = `run-input-${d.requestId}`;
        const messageStore = useMessageStore.getState();
        const alreadyApplied = messageStore.messages.some(
            message => message.uuid === d.requestId);
        useNotificationStore.getState().removeNotification(key);
        // 先结束当前 assistant 段，再插入 steering user 消息；Run 本身仍保持运行中。
        // 重连后可能重放同一 applied receipt；此时快照已含该 user 消息，
        // 不得再次封口随后正在生成的 assistant 段。
        if (!alreadyApplied) messageStore.finalizeAssistantSegment(runtimePartitionKey(d.eventContext));
        messageStore.addMessage({
            type: 'user',
            uuid: d.requestId,
            timestamp: d.appliedAt,
            content: [{ type: 'text', text: d.text }],
            meta: { steering: true },
        } as Message);
        useNotificationStore.getState().addNotification({
            key,
            level: 'success',
            message: '运行中指令已应用',
            timeout: 4000,
        });
    },
    'run_input_rejected': (d: {
        requestId: string;
        code: string;
        message: string;
    }) => {
        const key = `run-input-${d.requestId}`;
        useNotificationStore.getState().removeNotification(key);
        useNotificationStore.getState().addNotification({
            key,
            level: 'error',
            message: d.message || `运行中指令未应用（${d.code}）`,
            timeout: 8000,
        });
        if (d.code === 'NO_ACTIVE_RUN') {
            useSessionStore.getState().setStatus('idle');
        }
    },

    // === messageStore + sessionStore (2 种) ===
    'error':              (d) => handleError(d, d.eventContext),
    'compact_complete':   (d) => handleCompactComplete(d, d.eventContext),

    // === messageStore + sessionStore (1 种) ===
    'message_complete':   (d) => handleMessageComplete(d, d.eventContext),

    // === sessionStore (2 种) ===
    'compact_start':      (d)  => {
        if (isRootRuntimeEvent(d.eventContext)) {
            useSessionStore.getState().setStatus('compacting');
        }
    },
    'rate_limit':         (d) => useSessionStore.getState().handleRateLimit(d),

    // === permissionStore + sessionStore (1 种) ===
    'permission_request': (d) => handlePermissionRequest(d, useSessionStore.getState().sessionId),

    // === activityStore: 权限拒绝后清除 changedFiles (1 种) ===
    'tool_permission_denied': (d: ToolPermissionDeniedPayload & Partial<RuntimeServerEnvelope>) => {
        if (d.eventContext && !isRootRuntimeEvent(d.eventContext)) return;
        useActivityStore.getState().markToolUseDenied(activityKey(d.eventContext?.runId, d.toolUseId));
    },

    // === costStore (1 种) ===
    'cost_update':        (d) => useCostStore.getState().updateCost(d),

    // === taskStore (7 种，兼容旧 Agent* 与新 agent_* 生命周期) ===
    'task_update':        (d) => useTaskStore.getState().updateTask(d.taskId, d),
    'agent_spawn':        (d) => useTaskStore.getState().addAgentTask(d),
    'agent_update':       (d) => useTaskStore.getState().updateAgentTask(d.taskId, d.progress),
    'agent_complete':     (d) => useTaskStore.getState().completeAgentTask(d.taskId, d.result),
    'agent_started':      (d: { agentId: string; prompt: string }) => {
        const task = {
            taskId: d.agentId,
            agentName: d.agentId,
            agentType: 'subagent',
        };
        useTaskStore.getState().addAgentTask(task);
        useTaskStore.getState().updateAgentTask(d.agentId, d.prompt);
        useCoordinatorStore.getState().addAgentTask({ type: 'agent_spawn', ...task });
        useCoordinatorStore.getState().updateAgentTask(d.agentId, d.prompt);
    },
    'agent_completed':    (d: {
        agentId: string;
        result: string;
        eventContext: RuntimeEventContext;
    }) => {
        finalizeAgentRuntimePartition(
            d.eventContext,
            `Agent ${d.agentId} completed before this tool reported a terminal result.`,
        );
        useTaskStore.getState().completeAgentTask(d.agentId, d.result);
        useCoordinatorStore.getState().completeAgentTask(d.agentId, d.result);
    },
    'agent_failed':       (d: {
        agentId: string;
        error: string;
        eventContext: RuntimeEventContext;
    }) => {
        finalizeAgentRuntimePartition(
            d.eventContext,
            `Agent ${d.agentId} failed before this tool reported a terminal result.`,
        );
        useTaskStore.getState().failAgentTask(d.agentId, d.error);
        useCoordinatorStore.getState().failAgentTask(d.agentId, d.error);
    },

    // === appUiStore (3 种) ===
    'elicitation':        (d) => {
        useAppUiStore.getState().showElicitationDialog(d);
        if (d.interactionId) void import('./stompClient').then(({ send }) =>
            send('/app/interaction-received', { interactionId: d.interactionId }));
    },
    'interaction_updated': (d: InteractionUpdatedPayload) => {
        pendingInteractionAcks.delete(d.interactionId);
        const deadline = clientDeadline(d.decisionDeadlineAt, d.serverNow);
        if (deadline === undefined) {
            console.warn('[WS] interaction_updated: deadline computation failed, store not updated', {
                interactionId: d.interactionId,
                decisionDeadlineAt: d.decisionDeadlineAt,
                serverNow: d.serverNow,
            });
            return;
        }
        usePermissionStore.getState().updateInteractionDeadline(d.interactionId, deadline, d.version);
        useAppUiStore.getState().updateElicitationDeadline(d.interactionId, deadline, d.version);
    },
    'interaction_terminal': (d: InteractionTerminalPayload) => {
        pendingInteractionAcks.delete(d.interactionId);
        usePermissionStore.getState().removeInteraction(d.interactionId);
        if (d.interactionType === 'elicitation'
            && useAppUiStore.getState().elicitationDialog?.interactionId === d.interactionId) {
            useAppUiStore.getState().dismissElicitationDialog(d.interactionId);
        }
    },
    'prompt_suggestion':  (d) => useAppUiStore.getState().setPromptSuggestion(d),
    'speculation_result': (d) => useAppUiStore.getState().updateSpeculation(d),

    // === bridgeStore (1 种) ===
    'bridge_status':      (d) => useBridgeStore.getState().updateBridgeStatus(d),

    // === notificationStore (1 种) ===
    'notification':       (d) => {
        if (d.key.startsWith('cancellation-pending:')) {
            const context = d.eventContext;
            if (!context.sessionId || !context.runId || !isRootRuntimeEvent(context)
                    || d.key !== `cancellation-pending:${context.runId}`
                    || completedCancellationRuns.has(cancellationKey(context.sessionId, context.runId))) return;
            useNotificationStore.getState().addCancellationNotice(context.sessionId, context.runId, d);
            return;
        }
        useNotificationStore.getState().addNotification(d);
    },

    // === inboxStore (1 种) ===
    'teammate_message':   (d) => {
        useInboxStore.getState().addInboxMessage(d);
        useCoordinatorStore.getState().addMailboxEvent({
            from: d.fromId,
            to: 'coordinator',
            messageSize: new TextEncoder().encode(d.content).byteLength,
            contentType: 'task_spec',
            timestamp: Date.now(),
        });
    },

    // === mcpStore (1 种) ===
    'mcp_tool_update':    (d) => useMcpStore.getState().updateMcpTools(d),

    // === mcpStore: MCP 健康状态 (1 种) ===
    'mcp_health_status':  (d: { serverName: string; status: string; consecutiveFailures?: number; lastSuccessfulPing?: number; timestamp?: number }) => {
        useMcpStore.getState().updateHealthStatus({
            serverName: d.serverName,
            status: d.status,
            consecutiveFailures: d.consecutiveFailures ?? 0,
            lastSuccessfulPing: d.lastSuccessfulPing ?? null,
            timestamp: d.timestamp ?? Date.now(),
        });
    },

    // === mcpStore: M4 工具调用进度 (1 种) ===
    'mcp_tool_progress':  (d: { progressToken: string; serverName: string; toolName: string; progress: number; total: number; message: string; runId?: string; toolUseId?: string; terminal: boolean }) => {
        useMcpStore.getState().updateMcpProgress({
            type: 'mcp_tool_progress',
            progressToken: d.progressToken,
            serverName: d.serverName,
            toolName: d.toolName,
            progress: d.progress ?? 0,
            total: d.total ?? 0,
            message: d.message ?? '',
            runId: d.runId,
            toolUseId: d.toolUseId,
            terminal: d.terminal,
        });
    },

    // === 断线重连 (1 种) ===
    'session_restored':   (d) => handleSessionRestore(d),

    // === 心跳 (1 种) ===
    'pong':               ()  => { /* 连接存活确认, 重置超时计时器 */ },

    // === 新增: 压缩进度/token警告/中断确认 (3 种) ===
    'compact_event':      (d: {
        phase: string;
        usagePercent: number;
        eventContext: RuntimeEventContext;
    }) => {
        if (isRootRuntimeEvent(d.eventContext) && d.phase === 'warning') {
            useNotificationStore.getState().addNotification({
                key: 'compact-warning',
                level: 'warning',
                message: `\u4e0a\u4e0b\u6587\u4f7f\u7528\u7387 ${d.usagePercent}%\uff0c\u5373\u5c06\u81ea\u52a8\u538b\u7f29`,
                timeout: 5000,
            });
        }
    },
    'token_warning':      (d: { currentTokens: number; maxTokens: number; usagePercent: number; warningLevel: string }) => {
        useNotificationStore.getState().addNotification({
            key: 'token-warning',
            level: d.warningLevel === 'critical' ? 'error' : 'warning',
            message: `Token \u4f7f\u7528\u7387 ${d.usagePercent}% (${d.currentTokens}/${d.maxTokens})`,
            timeout: 5000,
        });
        useMessageStore.getState().setTokenWarning(d as TokenWarningPayload);
    },
    'interrupt_ack':      () => {
        // Receipt is not a terminal fact. Durable completion or a restored
        // runtime snapshot determines when the execution becomes idle.
    },
    // === 新增: 模型/权限模式切换确认 (2 种) ===
    'model_changed':            (d: { model: string }) => {
        useSessionStore.getState().setModel(d.model);
    },
    // === 智能模型路由通知（图片自动路由到视觉模型）===
    // 后端在用户当前模型不支持图片时自动切换到视觉模型，并推送本事件用于 UI 提示。
    'model_routed':             (d: { originalModel: string; routedModel: string; routedModelName: string; reason: string }) => {
        const message = d.reason
            || `图片已自动路由到 ${d.routedModelName} 处理（原模型 ${d.originalModel} 不支持图片）`;
        useNotificationStore.getState().addNotification({
            key: `model-routed-${d.routedModel}`,
            level: 'info',
            message,
            timeout: 6000,
        });
    },
    'permission_mode_changed':  (d: { mode: string; requestId?: string }) => {
        // 后端枚举为大写，前端使用小写稳定值。
        const normalizedMode = d.mode.toLowerCase();
        if (!isPermissionMode(normalizedMode)) {
            console.error('[Protocol] Invalid permission mode:', d.mode);
            return;
        }
        // 服务端确认是唯一的主动切换提交点。
        usePermissionStore.getState().setPermissionMode(normalizedMode, d.requestId);
        // 通知用户权限模式已变更
        useNotificationStore.getState().addNotification({
            key: 'permission-mode-changed',
            level: 'info',
            message: `权限模式已切换为: ${normalizedMode}`,
            timeout: 3000,
        });
    },
    // === 新增: 命令结果/文件回退完成 (2 种) ===
    'command_result':     (d: { command: string; resultType: 'text' | 'jsx' | 'prompt'; output?: string; data?: Record<string, unknown> }) => {
        if (d.resultType === 'jsx' && d.data && openCommandPanel(d.data)) return;
        if (d.resultType === 'jsx' && d.data?.component === 'SessionExecutionPreferences' && typeof d.data.sessionId === 'string') {
            void useExecutionPreferencesStore.getState().load(d.data.sessionId);
            useMessageStore.getState().addMessage({ type: 'system', uuid: generateUUID(), timestamp: Date.now(), subtype: 'command_result', content: `/${d.command}: ${String(d.data.message ?? '会话执行设置已更新')}` });
            return;
        }
        if (d.resultType === 'jsx' && d.data?.component === 'KeybindingsEditor') {
            useDialogStore.getState().openDialog('keybindings');
            return;
        }
        if (d.resultType === 'jsx' && d.data?.component === 'EditorPreferences') {
            void useEditorPreferencesStore.getState().load();
            useMessageStore.getState().addMessage({ type: 'system', uuid: generateUUID(), timestamp: Date.now(), subtype: 'command_result', content: `/${d.command}: ${String(d.data.message ?? '编辑器设置已更新')}` });
            return;
        }
        if (d.resultType === 'jsx' && d.data) {
            // JSX 类型: 创建带 metadata 的 system Message
            useMessageStore.getState().addMessage({
                type: 'system',
                uuid: generateUUID(),
                timestamp: Date.now(),
                content: '',
                subtype: 'jsx_result',
                metadata: { command: d.command, ...d.data },
            } as Message);
        } else if (d.resultType === 'prompt') {
            // PROMPT 命令: 显示简洁的加载指示器（不含完整提示词）
            useMessageStore.getState().addMessage({
                type: 'system',
                uuid: generateUUID(),
                timestamp: Date.now(),
                content: `AI 正在处理 /${d.command} 命令...`,
                subtype: 'prompt_executing',
            } as Message);
        } else {
            // TEXT 类型: LOCAL 命令结果，保持原有行为
            useMessageStore.getState().addMessage({
                type: 'system',
                uuid: generateUUID(),
                timestamp: Date.now(),
                content: `/${d.command}: ${d.output ?? ''}`,
                subtype: 'command_result',
            } as Message);
        }
    },
    'rewind_complete':    (d: { messageId: string; files: string[] }) => {
        useNotificationStore.getState().addNotification({
            key: `rewind-${d.messageId}`,
            level: 'info',
            message: `\u5df2\u56de\u9000 ${d.files.length} \u4e2a\u6587\u4ef6`,
            timeout: 5000,
        });
    },
    // === #37: Token 预算续写 nudge (1 种) ===
    'token_budget_nudge':  (d: { pct: number; currentTokens: number; budgetTokens: number }) => {
        useMessageStore.getState().setTokenBudgetState({
            pct: d.pct,
            currentTokens: d.currentTokens,
            budgetTokens: d.budgetTokens,
            visible: true,
        });
    },

    // === #38-40: Swarm 消息 (3 种) ===
    'swarm_state_update':  (d: import('@/types').SwarmStateUpdatePayload & Partial<RuntimeServerEnvelope>) => {
        useSwarmStore.getState().updateSwarmState(d);
        useCoordinatorStore.getState().updateSwarmState(d);
        const owner = d.eventContext?.sessionId ?? d._sessionId;
        if (owner && owner === boundSessionId && owner === useSessionStore.getState().sessionId
            && (!d._sessionId || d._sessionId === owner)) {
            anomalyEngine.applySnapshot(d, owner);
        }
    },
    'worker_progress':     (d: import('@/types').WorkerProgressPayload) => {
        useSwarmStore.getState().updateWorkerProgress(d);
        useCoordinatorStore.getState().updateWorkerProgress(d);

    },
    // === #41: Coordinator 工作流 (1 种) ===
    'workflow_phase_update': (d: import('@/types').WorkflowPhaseUpdatePayload) => {
        useCoordinatorStore.getState().updateWorkflowPhase(d);
    },

    // === 会话列表变更通知 (1 种) ===
    'session_list_updated': () => {
        // 延迟 200ms 再通知刷新，确保数据库落盘完成（SQLite WAL 可见性）
        setTimeout(() => {
            window.dispatchEvent(new CustomEvent('session-list-updated'));
        }, 200);
    },

    // === messageStore: 记忆变更通知 (1 种, 配合 P0-2 统一存储) ===
    'memory_update': (d: { action: 'created' | 'updated' | 'deleted'; entry?: Record<string, unknown>; entryId?: string }) => {
        useMessageStore.getState().addMessage({
            type: 'system',
            uuid: generateUUID(),
            timestamp: Date.now(),
            content: '',
            subtype: 'memory_update',
            metadata: d,
        } as Message);
    },

    // === planStore: Plan Mode 更新 (1 种) ===
    'plan_update': (d: {
        isPlanMode: boolean;
        planName?: string;
        planOverview?: string;
        steps?: PlanStep[];
        currentStepId?: string;
    }) => {
        const store = usePlanStore.getState();
        if (d.isPlanMode !== undefined) {
            d.isPlanMode
                ? store.enablePlanMode(d.planName || '', d.planOverview || '')
                : store.disablePlanMode();
        }
        if (d.steps) store.setSteps(d.steps);
        if (d.currentStepId) store.setCurrentStep(d.currentStepId);
    },

    // === messageStore: 差异化升级 v1.5 §4.5 C — 结构化输出自动可视化 (1 种) ===
    'visualization': (d: { uuid?: string; ts?: number; viewType: string; props?: Record<string, unknown> }) => {
        useMessageStore.getState().addMessage({
            type: 'visualization',
            uuid: d.uuid ?? generateUUID(),
            timestamp: d.ts ?? Date.now(),
            viewType: d.viewType,
            props: d.props ?? {},
        } as Message);
    },

    // === APOS / Runtime Verification: 验证结果 + 验证进度 (2 种) ===
    'verification_result': (d: any) => {
        try {
            // PR-C.6 路径：运行时验证（Runtime Verification）— payload 含 verdict/bundleId
            if ('verdict' in d) {
                useJourneyVerifyStore.getState().setResult(
                    d.verdict,
                    d.bundleId ?? '',
                    d.errorMessage ?? '',
                );
                return;
            }

            // Phase 2 路径：payload 直接包含 signal 字段（由 VerifyCheckService.pushVerificationResult 推送）
            if ('signal' in d && 'overallStatus' in d) {
                const response: import('@/types/apos').VerifyCheckResponse = {
                    results: d.results ?? [],
                    heuristic: d.heuristic ?? { affectedApiCount: 0, indirectImpactCount: 0, potentialImpactCount: 0, hasHighConfidenceImpact: false, truncated: false, filesAffected: [] },
                    signal: d.signal,
                    signalReason: d.signalReason ?? '',
                    overallStatus: d.overallStatus,
                    duration: d.duration ?? 0,
                    timestamp: d.timestamp ?? new Date().toISOString(),
                };
                useInsightStore.getState().handleVerificationResult(response);
                return;
            }

            // Phase 1 兼容路径：payload 包含 operationId + result（旧版 legacy-checks 推送）
            const { operationId, result } = d;
            if (!operationId || !result) {
                console.warn('[APOS] verification_result missing fields:', d);
                return;
            }
            const assessment = mapRunChecksResponseToRiskAssessment(result);
            useInsightStore.getState().addAssessment(operationId, assessment);
        } catch (err) {
            console.error('[APOS] Failed to process verification_result:', err);
        }
    },
    'verify_progress': (d: any) => {
        // PR-C.6 路径：运行时验证步骤进度（含 stepIndex/action/ok/durationMs）
        if (typeof d?.stepIndex === 'number' && typeof d?.action === 'string') {
            useJourneyVerifyStore.getState().addStepProgress({
                stepIndex: d.stepIndex,
                action: d.action,
                ok: !!d.ok,
                durationMs: typeof d.durationMs === 'number' ? d.durationMs : 0,
            });
            return;
        }
        // 旧路径：APOS 文件级进度（operationId + check + progress）
        console.debug('[APOS] verify_progress:', d.operationId, d.check, d.progress);
    },

    // Keep references only. Opening the notice rechecks REST ownership,
    // provenance, run and verdict before displaying any evidence.
    'verify_attention': (d: Extract<ServerMessage, { type: 'verify_attention' }>) => {
        useEvidenceStore.getState().addAttention({
            sessionId: d.sessionId,
            bundleId: d.bundleId,
            runId: d.eventContext.runId!,
            timestamp: d.timestamp,
        });
    },
};

// ==================== 跨 Store 私有方法 ====================

/** 权限请求 — permissionStore + sessionStore */
function handlePermissionRequest(data: PermissionRequest, sessionId: string | null): void {
    usePermissionStore.getState().showPermission(data);
    useSessionStore.getState().setStatus('waiting_permission');
    // 只有 Store 已接收并能展示该请求后才发送 ACK，避免后端误以为用户已经看到弹窗。
    queueInteractionAck(sessionId, data.interactionId, data.deliveryGeneration, data.toolUseId);
}

/**
 * 助手回合完成 — messageStore + sessionStore
 * v1.53.0: 不再更新 costStore，费用由 #15 cost_update 权威推送
 */
function handleMessageComplete(
    data: MessageCompletePayload,
    context: RuntimeEventContext,
): void {
    const rootEvent = isRootRuntimeEvent(context);
    // Child model streams are execution diagnostics owned by the Agent card,
    // not conversation messages. The agent_* lifecycle event carries their
    // terminal state and result into taskStore/coordinatorStore.
    if (!rootEvent) return;
    if (context.sessionId && context.runId && data.stopReason !== 'tool_use') completeCancellationNotice(context.sessionId, context.runId);
    const epoch = boundBindingEpoch;
    // 延迟 finalizeStream，确保最后的 stream_delta 已渲染
    queueMicrotask(() => {
        const currentSessionId = useSessionStore.getState().sessionId;
        const hasCommittedMessages = rootEvent && Array.isArray(data.committedMessages);
        if (epoch !== boundBindingEpoch || (context.sessionId && context.sessionId !== currentSessionId)
            || (data.sessionId && data.sessionId !== currentSessionId)) return;
        const partitionKey = conversationTerminalPartition(context);
        if (partitionKey === null) return;
        if (hasCommittedMessages && currentSessionId && context.runId) {
            useToolPresentationStore.getState().bindCommitted(currentSessionId, context.runId, data.committedMessages ?? []);
        }
        const reconciled = hasCommittedMessages
            ? useMessageStore.getState().reconcileCommittedRun(
                data.replaceAfterMessageId ?? null,
                data.committedMessages ?? [],
            )
            : false;
        if (!reconciled) {
            if (hasCommittedMessages) {
                recoverAuthoritativeSession(currentSessionId);
                return;
            }
            useMessageStore.getState().finalizeStream(data.usage, partitionKey, {
                endConversationRun: data.stopReason !== 'tool_use',
            });
        }
        // ★ 回合结束时清除 token budget 状态
        if (rootEvent) useMessageStore.getState().clearTokenBudgetState();
        if (rootEvent && data.stopReason !== 'tool_use') {
            useSessionStore.getState().setStatus('idle');
        }
    });
    // stopReason === 'tool_use' 时保持 streaming 状态，等待工具结果
}

function recoverAuthoritativeSession(sessionId: string | null): void {
    if (!sessionId) {
        useMessageStore.getState().finalizeStream({
            inputTokens: 0,
            outputTokens: 0,
            cacheReadInputTokens: 0,
            cacheCreationInputTokens: 0,
        });
        useSessionStore.getState().setStatus('idle');
        return;
    }
    resetBoundSession();
    void import('@/services/sessionActivation')
        .then(({ activateSessionCandidate }) => activateSessionCandidate(sessionId))
        .then(result => {
            if (result.status !== 'failed') return;
            useSessionStore.getState().setStatus('idle');
            useNotificationStore.getState().addNotification({
                key: 'message-reconciliation-failed',
                level: 'error',
                message: '任务已完成，但会话同步失败；当前内容已保留，请刷新后重试',
                timeout: 0,
            });
        })
        .catch(() => {
            useSessionStore.getState().setStatus('idle');
            useNotificationStore.getState().addNotification({
                key: 'message-reconciliation-failed',
                level: 'error',
                message: '任务已完成，但会话同步失败；当前内容已保留，请刷新后重试',
                timeout: 0,
            });
        });
}

/** API 错误 — messageStore + sessionStore */
function handleError(
    data: Extract<ServerMessagePayload, { type: 'error' }>,
    context: RuntimeEventContext,
): void {
    // Child failures are surfaced by agent_failed/task_update. Projecting the
    // same error here would insert a global system message into the root chat.
    if (!isRootRuntimeEvent(context)) return;
    if (data.code === 'query_busy') {
        useNotificationStore.getState().addNotification({
            key: 'query-busy', level: 'warning', message: data.message, timeout: 8000,
        });
        // A direct refusal has no Run. Replace only the sender's optimistic
        // transcript with a fresh snapshot. Never resend the rejected input.
        // Older servers may instead broadcast the error on the active Run.
        const session = context.sessionId;
        const epoch = boundBindingEpoch;
        if (session && !context.runId && epoch) {
            void import('./stompClient').then(({ sendToServer }) => {
                if (activeRecoveryId || boundBindingEpoch !== epoch || boundSessionId !== session
                        || useSessionStore.getState().sessionId !== session) return;
                return bindSessionAndWait(session, payload => sendToServer('/app/bind-session', payload))
                    .then(restored => {
                        if (!restored && !activeRecoveryId && boundBindingEpoch === epoch) bindingFailed();
                    });
            }).catch(bindingFailed);
        }
        return;
    }
    if (data.code === 'CANCELLATION_PERSISTENCE_PENDING') {
        useNotificationStore.getState().addNotification({ key: `cancellation-pending:${context.runId ?? 'unknown'}`, level: 'warning', message: data.message, timeout: 0 });
        return;
    }
    if (data.requestId) {
        const permission = usePermissionStore.getState();
        if (permission.pendingModeChange?.requestId === data.requestId) permission.clearModeChange();
        useNotificationStore.getState().addNotification({ key: data.requestId, level: 'error', message: data.message });
        return;
    }
    if (data.code === 'COMMAND_ERROR' || data.code === 'COMMAND_NOT_FOUND') {
        useMessageStore.getState().addMessage({ type: 'system', uuid: generateUUID(), timestamp: Date.now(), subtype: 'command_result', content: `命令执行失败：${data.message}`, errorCode: data.code, retryable: false });
        return;
    }
    const partition = conversationTerminalPartition(context);
    if (partition === null) return;
    const interrupted = data.code === 'MODEL_RESPONSE_INTERRUPTED' || data.errorCode === 'MODEL_RESPONSE_INTERRUPTED';
    if (data.errorCode && !interrupted) {
        useNotificationStore.getState().addNotification({ key: `provider-error-${data.errorCode}`, level: 'error', message: data.message, timeout: 0 });
    }
    if (interrupted) {
        const awaitingApproval = new Set(usePermissionStore.getState().pendingPermissions
            .filter(request => request.source !== 'subagent' && request.actorType !== 'descendant'
                && (!request.actorRunId || request.actorRunId === context.runId))
            .map(request => request.toolUseId));
        useMessageStore.getState().interruptRunningToolCalls(partition, awaitingApproval);
    } else {
        useMessageStore.getState().failAllRunningToolCalls(data.message, partition);
    }
    useMessageStore.getState().finalizeStream(EMPTY_USAGE, partition, { endConversationRun: true });
    useMessageStore.getState().addMessage({
        type: 'system',
        uuid: generateUUID(),
        timestamp: Date.now(),
        content: data.message,
        subtype: data.errorCode && !interrupted ? 'provider_error' : 'error',
        errorCode: interrupted ? 'MODEL_RESPONSE_INTERRUPTED' : data.errorCode ?? data.code,
        retryable: interrupted ? false : data.retryable,
        metadata: {
            ...(context.runId ? { runId: context.runId } : {}),
            ...(context.sourceTaskId ? { sourceTaskId: context.sourceTaskId } : {}),
            ...(context.sourceRunId ? { sourceRunId: context.sourceRunId } : {}),
            ...(data.httpStatus !== undefined ? { httpStatus: data.httpStatus } : {}),
            ...(data.upstreamOutcome ? { upstreamOutcome: data.upstreamOutcome } : {}),
            ...(data.usageStatus ? { usageStatus: data.usageStatus } : {}),
        },
    } as Message);
    useSessionStore.getState().setStatus('idle');
}

/** 上下文压缩完成 — messageStore + sessionStore */
function handleCompactComplete(data: {
    summary?: string; tokensSaved?: number;  // 旧格式: 自动压缩
    displayText?: string; compactionData?: Record<string, unknown>;  // 新格式: /compact 手动压缩
}, context: RuntimeEventContext): void {
    // 子 Run 的上下文只属于该 Agent。即使后端错误投影压缩事件，也不得改变根
    // 会话状态或插入全局分割线。控制面手动 /compact 的空归属仍视为根事件。
    if (!isRootRuntimeEvent(context)) return;
    // 自动压缩属于 QueryEngine 运行的一部分；独立 /compact 完成才回到 idle。
    useSessionStore.getState().setStatus(data.compactionData ? 'idle' : 'streaming');
    if (data.compactionData) {
        // 新格式: 来自 /compact 命令
        useMessageStore.getState().addMessage({
            type: 'system',
            uuid: generateUUID(),
            timestamp: Date.now(),
            content: data.displayText ?? '',
            subtype: 'compact_result',
            metadata: data.compactionData,
        } as Message);
    } else {
        // 旧格式: 来自自动压缩
        useMessageStore.getState().addMessage({
            type: 'system',
            uuid: generateUUID(),
            timestamp: Date.now(),
            content: `上下文已压缩，节省 ${data.tokensSaved ?? 0} tokens`,
            subtype: 'compact_boundary',
        } as Message);
    }
}

/**
 * 断线重连恢复 — 全量同步
 * messageStore + sessionStore + bridgeStore + notificationStore
 */
function handleSessionRestore(data: {
    bindRequestId: string;
    bindingEpoch: number;
    protocolVersion: number;
    messages: Message[];
    activities?: ActivityData[];
    totalActivityCount?: number;
    hasMore?: boolean;
    metadata: {
        sessionId: string;
        workingDirectory?: string;
        model: string;
        permissionMode: string;
        status: 'idle' | 'interrupted';
        purpose?: 'chat' | 'mcp';
    };
    runSnapshot?: RuntimeRunSnapshot | null;
    taskTree?: RuntimeTaskSnapshot[];
    taskDependencies?: TaskDependencySnapshot[];
    snapshotEventSeq?: number;
    activeToolCalls?: Array<{
        toolUseId: string;
        toolName: string;
        input: unknown;
        startedAt?: number;
        phase?: 'preparing' | 'running';
        eventContext?: RuntimeEventContext;
    }>;
    costSummary?: { turnCost?: number | null; sessionCost?: number; totalCost?: number; usage?: Usage; usageComplete?: boolean; sessionPricingStatus?: PricingStatus; totalPricingStatus?: PricingStatus };
}): void {
    const pending = pendingBinds.get(data.bindRequestId);
    if (!pending || pending.sessionId !== data.metadata.sessionId
            || pending.bindingEpoch !== data.bindingEpoch) return;
    if (pending.isCurrent && !pending.isCurrent()) {
        finishBind(data.bindRequestId, false, false);
        return;
    }
    if (data.protocolVersion !== WS_PROTOCOL_VERSION) {
        console.error('[Protocol] Rejected session snapshot from unsupported WS version:',
            data.protocolVersion);
        return;
    }
    const restoredPermissionMode = data.metadata.permissionMode?.toLowerCase();
    if (!isPermissionMode(restoredPermissionMode)) {
        console.error('[Protocol] Invalid restored permission mode:',
            data.metadata.permissionMode);
        return;
    }
    if (data.snapshotEventSeq !== undefined && data.snapshotEventSeq >= 0) {
        durableEventHighWaterBySession.set(
            data.metadata.sessionId,
            Math.max(
                durableEventHighWaterBySession.get(data.metadata.sessionId) ?? 0,
                data.snapshotEventSeq,
            ),
        );
    }
    const restoredRunId = data.runSnapshot?.id ?? null;
    const restoredRunTerminal = data.runSnapshot
        && ['completed', 'failed', 'cancelled', 'interrupted'].includes(data.runSnapshot.status);
    for (const notice of Object.values(useNotificationStore.getState().cancellationNotices)) {
        if (notice.sessionId === data.metadata.sessionId
                && (notice.runId !== restoredRunId || restoredRunTerminal)) {
            completeCancellationNotice(notice.sessionId, notice.runId);
        }
    }
    if (restoredRunId && restoredRunTerminal) {
        completeCancellationNotice(data.metadata.sessionId, restoredRunId);
    }
    useNotificationStore.getState().showCancellationNotices(data.metadata.sessionId, restoredRunId);
    // 1. 重置序列号
    resetSequence();

    // 2. 这个 matching restore 是 Session 投影的唯一提交点。
    // 所有 session-scoped Store 先无条件清空，再用快照替换；空快照也是权威值。
    useToolPresentationStore.getState().activate(data.metadata.sessionId, true);
    usePermissionStore.getState().clearPermissions();
    useAppUiStore.setState({ elicitationDialog: null });
    useTaskStore.getState().replaceTasks(projectRestoredTasks(
        data.metadata.sessionId, data.taskTree ?? [], data.taskDependencies ?? [],
    ));
    useCoordinatorStore.getState().clearAll();
    useSwarmStore.getState().clearAll();
    useInboxStore.setState({ messages: [], unreadCount: 0 });
    usePlanStore.setState({
        isPlanMode: false,
        planName: '',
        planOverview: '',
        steps: [],
        currentStepId: null,
        history: [],
    });
    useInsightStore.getState().clearAll();
    useAnomalyStore.setState({
        activeAnomalies: [],
        resolvedHistory: [],
        cooldownMap: new Map(),
    });
    useJourneyVerifyStore.getState().reset();
    useEvidenceStore.getState().reset();
    useRunStore.setState({
        manifests: new Map(),
        verificationResults: new Map(),
        recoverySnapshots: new Map(),
        recoveryEventSeq: new Map(),
    });

    // 3. 原子替换消息历史和仍在运行的工具投影。
    const runStatus = data.runSnapshot?.status;
    const runCanHaveActiveTools = runStatus === 'running'
        || runStatus === 'cancelling'
        || runStatus === 'waitingDependencies'
        || runStatus === 'waitingInteraction';
    useMessageStore.getState().restoreSessionSnapshot(
        data.messages,
        runCanHaveActiveTools ? (data.activeToolCalls ?? [])
            .filter(call => !call.eventContext || (isRootRuntimeEvent(call.eventContext)
                && (!call.eventContext.sessionId || call.eventContext.sessionId === data.metadata.sessionId)
                && (!call.eventContext.runId || call.eventContext.runId === restoredRunId)))
            .map(call => ({
                ...call,
                runtimePartitionKey: call.eventContext
                    ? runtimePartitionKey(call.eventContext)
                    : data.runSnapshot?.id ? `run:${data.runSnapshot.id}` : 'root',
            })) : [],
        runCanHaveActiveTools ? restoredRunId : null,
    );
    if (data.runSnapshot?.id) {
        useRunStore.getState().replaceRecoverySnapshot(
            data.runSnapshot.id,
            data.runSnapshot as unknown as Record<string, unknown>,
            data.snapshotEventSeq ?? 0,
        );
    }

    // Transfer only the draft captured by this exact new-session bind. Do this
    // before changing Session state so mounted and deferred composers agree.
    if (pending.newSessionDraftId) {
        const transferred = usePromptDraftStore.getState().migrateFallbackTo(
            data.metadata.sessionId, pending.newSessionDraftId,
        );
        if (!transferred) {
            useNotificationStore.getState().addNotification({
                key: `prompt-draft-transfer:${pending.newSessionDraftId}:${data.metadata.sessionId}`,
                level: 'warning',
                message: '草稿未自动转移，首页与当前会话中的现有草稿均已保留。可返回首页继续编辑。',
                timeout: 8000,
            });
        }
    }
    // 4. 恢复会话元数据
    useSessionStore.getState().resumeSession(data.metadata.sessionId, data.metadata.workingDirectory);
    useSessionStore.setState({ model: data.metadata.model, purpose: data.metadata.purpose === 'mcp' ? 'mcp' : 'chat' });
    usePermissionStore.getState().setPermissionMode(restoredPermissionMode);
    // session_restored 是服务端 bind-session 的确认；只有收到它才记为已绑定。
    markSessionBound(data.metadata.sessionId);
    const snapshotSeq = data.snapshotEventSeq ?? 0;
    boundSnapshotThrough = Number.isSafeInteger(snapshotSeq) ? snapshotSeq : 0;
    boundBindingEpoch = data.bindingEpoch;
    boundBindRequestId = data.bindRequestId;

    // 5. 恢复状态
    if (data.metadata.status === 'interrupted' || data.runSnapshot?.status === 'interrupted') {
        useSessionStore.getState().setStatus('idle');
        useNotificationStore.getState().addNotification({
            key: 'session-restore-interrupted',
            level: 'warning',
            message: 'AI 输出在断线期间被中断，你可以发送消息继续对话',
            timeout: 8000,
        });
    } else if (data.runSnapshot?.status === 'running'
            || data.runSnapshot?.status === 'cancelling'
            || data.runSnapshot?.status === 'waitingDependencies') {
        useSessionStore.getState().setStatus('streaming');
    } else if (data.runSnapshot?.status === 'waitingInteraction') {
        useSessionStore.getState().setStatus('waiting_permission');
    } else {
        useSessionStore.getState().setStatus('idle');
    }

    useCostStore.getState().updateCost({
        sessionCost: data.costSummary?.sessionCost ?? 0,
        totalCost: data.costSummary?.totalCost ?? 0,
        usage: data.costSummary?.usage ?? {
            inputTokens: 0,
            outputTokens: 0,
            cacheReadInputTokens: 0,
            cacheCreationInputTokens: 0,
        },
        usageComplete: data.costSummary?.usageComplete ?? true,
        sessionPricingStatus: data.costSummary?.sessionCost == null ? 'unavailable' : data.costSummary.sessionPricingStatus,
        totalPricingStatus: data.costSummary?.totalCost == null ? 'unavailable' : data.costSummary.totalPricingStatus,
    });

    // 6. 更新连接状态
    useBridgeStore.getState().updateBridgeStatus({ status: 'connected', url: '' });

    // 7. 恢复 Activity 数据（从后端持久化存储，最多 50 条最近记录）
    useActivityStore.getState().restoreHistory(
        data.metadata.sessionId, data.activities ?? [], data.totalActivityCount, data.hasMore,
    );

    // The server replays pending interactions after this snapshot. A duplicate
    // REST request must neither hold the binding gate nor resurrect stale prompts.
    useNotificationStore.getState().removeNotification('session-sync-failed');
    finishBind(data.bindRequestId, true, true);
}

function projectRestoredTasks(
    sessionId: string, tree: RuntimeTaskSnapshot[], dependencies: TaskDependencySnapshot[],
): TaskState[] {
    const tasks = new Map(tree.filter(task => task.sessionId === sessionId).map(task => [task.id, task]));
    const edges = new Map(dependencies.map(edge => [edge.childTaskId, edge]));
    return Array.from(tasks.values(), task => {
        const projected = projectRestoredTask(task);
        const edge = edges.get(task.id);
        const parent = task.parentTaskId && tasks.get(task.parentTaskId);
        // Only a verified takeover can differ from the creating run. A retry cannot.
        if (edge && parent && parent.id === edge.parentTaskId
                && parent.rootTaskId === edge.rootTaskId && task.rootTaskId === edge.rootTaskId
                && parent.currentRunId && parent.currentRunId === (edge.parentTakeoverRunId ?? edge.parentRunId)
                && task.currentRunId && task.currentRunId === edge.childRunId
                && (!task.creatorRunId || task.creatorRunId === edge.parentRunId)) {
            projected.restoredDependency = edge;
        }
        return projected;
    });
}

function projectRestoredTask(task: RuntimeTaskSnapshot): TaskState {
    const createdAt = Date.parse(task.createdAt);
    const status: TaskState['status'] = (() => {
        switch (task.status) {
            case 'queued': return 'pending';
            case 'succeeded':
            case 'partial': return 'completed';
            case 'failed':
            case 'needsAttention': return 'failed';
            case 'cancelled': return 'cancelled';
            default: return 'running';
        }
    })();
    return {
        taskId: task.id,
        status,
        runtimeStatus: task.status,
        progress: task.reportedProgress,
        isCoordinator: task.parentTaskId === null,
        agentName: task.description,
        agentType: task.taskType,
        parentTaskId: task.parentTaskId ?? undefined,
        createdAt: Number.isNaN(createdAt) ? Date.now() : createdAt,
    };
}

interface BindRecoveryAuthority {
    sessionId: string;
    bindRequestId: string;
    bindingEpoch: number;
}

function isAuthoritativeBindRecovery(authority: BindRecoveryAuthority): boolean {
    return authority.bindingEpoch === nextBindingEpoch
        && authority.bindingEpoch === boundBindingEpoch
        && authority.bindRequestId === boundBindRequestId
        && authority.sessionId === boundSessionId
        && authority.sessionId === useSessionStore.getState().sessionId;
}

interface InteractionRefresh {
    authority: BindRecoveryAuthority;
    controller: AbortController;
    touched: Set<string>;
    cancelled: boolean;
    promise: Promise<void>;
}
let interactionRefresh: InteractionRefresh | null = null;

function cancelInteractionRefresh(): void {
    if (!interactionRefresh) return;
    interactionRefresh.cancelled = true;
    interactionRefresh.controller.abort();
    interactionRefresh = null;
}

/** Explicit conflict refresh only. WS replay remains the bind authority. */
export function recoverPendingInteractions(sessionId: string): Promise<void> {
    if (boundBindRequestId === null || boundBindingEpoch === 0 || activeRecoveryId
            || boundSessionId !== sessionId || useSessionStore.getState().sessionId !== sessionId) return Promise.resolve();
    if (interactionRefresh && isAuthoritativeBindRecovery(interactionRefresh.authority)) return interactionRefresh.promise;
    cancelInteractionRefresh();
    const entry: InteractionRefresh = {
        authority: { sessionId, bindRequestId: boundBindRequestId, bindingEpoch: boundBindingEpoch },
        controller: new AbortController(), touched: new Set(), cancelled: false, promise: Promise.resolve(),
    };
    interactionRefresh = entry;
    entry.promise = (async () => {
        const timeout = setTimeout(() => entry.controller.abort(), 8000);
        let onAbort!: () => void;
        const aborted = new Promise<never>((_, reject) => {
            onAbort = () => reject(new Error('INTERACTION_RECOVERY_TIMEOUT'));
            entry.controller.signal.addEventListener('abort', onAbort, { once: true });
        });
        try {
            const request = (async () => {
                const response = await fetch(`/api/interactions/pending?sessionId=${encodeURIComponent(sessionId)}`, {
                    headers: { 'X-Session-Id': sessionId }, signal: entry.controller.signal,
                });
                if (!response.ok) throw new Error(`INTERACTION_RECOVERY_${response.status}`);
                return await response.json() as InteractionView[];
            })();
            const pending = await Promise.race([request, aborted]);
            if (!isAuthoritativeBindRecovery(entry.authority) || entry.cancelled) return;
            for (const interaction of pending) {
                if (interaction.sessionId === sessionId && !entry.touched.has(interaction.interactionId)) handleInteractionCreated(interaction);
            }
        } catch (error) {
            if (!entry.cancelled) throw error;
        } finally {
            clearTimeout(timeout);
            entry.controller.signal.removeEventListener('abort', onAbort);
            if (interactionRefresh === entry) interactionRefresh = null;
        }
    })();
    return entry.promise;
}
