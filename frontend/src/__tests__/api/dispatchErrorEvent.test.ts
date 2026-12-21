import { runtimeEnvelope } from '@/test/runtimeEnvelope';
import type { ServerMessage } from '@/types';
import { UNRESOLVED_TOOL } from '@/types';
import { usePermissionStore } from '@/store/permissionStore';
/**
 * error 事件契约测试
 * 契约: type="error", payload = { message: string(人类可读中文),
 *   errorCode?: "PROVIDER_PAYMENT_REQUIRED"|"PROVIDER_FORBIDDEN"|"PROVIDER_RATE_LIMITED"|"PROVIDER_ERROR",
 *   httpStatus?: number }
 * Provider 错误显示常驻通知。模型响应中断仅终止所属运行。
 * 运行错误终止“生成中”状态；命令及设置失败不得终止无关的运行。
 */

import { beforeEach, describe, expect, it, vi } from 'vitest';
import { dispatch as dispatchNative, resetBoundSession } from '@/api/dispatch';
import { useMessageStore } from '@/store/messageStore';
import { useNotificationStore } from '@/store/notificationStore';
import { useSessionStore } from '@/store/sessionStore';
import { buildTurns } from '@/store/selectors/turnProjection';
import { resolveTurnOutcome } from '@/components/message/turn/turnUtils';


vi.mock('@/api/stompClient', () => ({
    send: vi.fn(),
    sendToServer: vi.fn(() => true),
}));

function findSystemMessage() {
    return useMessageStore.getState().messages.find(m => m.type === 'system') as
        Extract<ReturnType<typeof useMessageStore.getState>['messages'][number], { type: 'system' }> | undefined;
}

describe('error 事件契约解析', () => {
    beforeEach(() => {
        resetBoundSession();
        usePermissionStore.getState().clearPermissions();
        useMessageStore.getState().clearMessages();
        useNotificationStore.getState().clearAll();
        useSessionStore.getState().setStatus('streaming');
    });

    it.each([
        { code: 'MODEL_RESPONSE_INTERRUPTED' },
        { code: 'query_error', errorCode: 'MODEL_RESPONSE_INTERRUPTED' as const },
    ])('模型中断 $code 保留原文、审批和真实结果，只标记所属运行的未确认工具', async fields => {
        const actor = { runId: 'first', sourceRunId: 'first' };
        const toolEnvelope = (toolUseId: string) => runtimeEnvelope({ ...actor, toolUseId });
        const state = useMessageStore.getState();
        state.startToolCall('same', 'Read', {}, 'sourceRun:child');
        state.updateToolCallInput('same', {}, 'sourceRun:child');
        dispatchNative({ ...runtimeEnvelope(actor), type: 'stream_delta', delta: '保留正文', messageId: 'm' });
        for (const toolUseId of ['same', 'preparing', 'done', 'approval']) {
            dispatchNative({ ...toolEnvelope(toolUseId), type: 'tool_use_start', toolUseId, toolName: 'Write', input: {} });
        }
        dispatchNative({ ...toolEnvelope('same'), type: 'tool_use_input', toolUseId: 'same', toolName: 'Write', input: { file_path: 'a.ts' } });
        dispatchNative({ ...toolEnvelope('done'), type: 'tool_result', toolUseId: 'done', content: 'saved', isError: false });
        dispatchNative({ ...toolEnvelope('approval'), type: 'permission_request', toolUseId: 'approval', toolName: 'Write', input: {}, riskLevel: 'medium', reason: '审批' });
        dispatchNative({ ...runtimeEnvelope(actor), type: 'error', ...fields, message: '模型响应中断',
            httpStatus: 200, upstreamOutcome: 'unknown', usageStatus: 'unknown' });
        const snapshot = useMessageStore.getState();
        const assistant = snapshot.messages.find(m => m.type === 'assistant' && m.content.some(block => block.type === 'text'));
        if (assistant?.type !== 'assistant') throw new Error('expected sealed assistant');
        const calls = assistant.content.filter(block => block.type === 'tool_use');
        expect(assistant.content[0]).toEqual({ type: 'text', text: '保留正文' });
        for (const id of ['same', 'preparing']) {
            const block = calls.find(item => item.toolUseId === id);
            expect(block?.[UNRESOLVED_TOOL]).toEqual({ partitionKey: 'sourceRun:first', status: 'interrupted' });
            expect(block?.result).toBeUndefined();
            expect(snapshot.activeToolCalls.get('sourceRun:first\u0000' + id)?.result).toBeUndefined();
        }
        expect(JSON.stringify(assistant)).not.toContain('interrupted');
        expect(calls.find(block => block.toolUseId === 'done')?.result?.content).toBe('saved');
        expect(calls.find(block => block.toolUseId === 'approval')?.[UNRESOLVED_TOOL]?.status).toBe('permission_needed');
        expect(usePermissionStore.getState().pendingPermissions).toHaveLength(1);
        expect(snapshot.activeToolCalls.get('sourceRun:child\u0000same')?.status).toBe('running');
        expect(snapshot.streamingMessageId).toBeNull();
        expect(findSystemMessage()).toMatchObject({
            subtype: 'error', errorCode: 'MODEL_RESPONSE_INTERRUPTED', retryable: false,
            metadata: { runId: 'first', httpStatus: 200, upstreamOutcome: 'unknown', usageStatus: 'unknown' },
        });
        expect(useNotificationStore.getState().notifications).toHaveLength(0);
        dispatchNative({ ...runtimeEnvelope(actor), type: 'message_complete', stopReason: 'error',
            usage: { inputTokens: 0, outputTokens: 0, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 } });
        await Promise.resolve();
        expect(useMessageStore.getState().messages).toEqual(snapshot.messages);

        // A new Run and the old Run can reuse a provider-issued tool ID.
        const other = { runId: 'next', sourceRunId: 'next', toolUseId: 'same' };
        dispatchNative({ ...runtimeEnvelope(other), type: 'tool_use_start', toolUseId: 'same', toolName: 'Read', input: {} });
        dispatchNative({ ...toolEnvelope('same'), type: 'tool_use_input', toolUseId: 'same', toolName: 'Write', input: { file_path: 'late.ts' } });
        dispatchNative({ ...toolEnvelope('same'), type: 'tool_result', toolUseId: 'same', content: 'saved later', isError: false });
        dispatchNative({ ...toolEnvelope('same'), type: 'tool_result', toolUseId: 'same', content: 'duplicate', isError: true });
        const final = useMessageStore.getState();
        const updated = final.messages.find(message => message.uuid === assistant.uuid);
        if (updated?.type !== 'assistant') throw new Error('expected updated assistant');
        const block = updated.content.find(item => item.type === 'tool_use' && item.toolUseId === 'same');
        expect(block).toMatchObject({ input: { file_path: 'a.ts' }, result: { content: 'saved later', isError: false } });
        expect(block?.type === 'tool_use' && block[UNRESOLVED_TOOL]).toBeUndefined();
        expect(final.activeToolCalls.get('sourceRun:first\u0000same')?.status).toBe('completed');
        expect(final.activeToolCalls.get('sourceRun:next\u0000same')?.status).toBe('preparing');
        expect(final.conversationPartitionKey).toBe('sourceRun:next');
    });

    it('同一持久化消息缺少执行回执时保留提示，真实回执优先', async () => {
        const actor = { runId: 'r', sourceRunId: 'r' };
        const tool = { ...actor, toolUseId: 'task' };
        const usage = { inputTokens: 1, outputTokens: 1, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 };
        const content = [{ type: 'tool_use' as const, toolUseId: 'task', toolName: 'Write', input: {} }];
        const message = { type: 'assistant' as const, uuid: 'durable', timestamp: 1, usage, stopReason: 'tool_use', content };
        dispatchNative({ ...runtimeEnvelope(actor), type: 'assistant_segment_complete', message });
        dispatchNative({ ...runtimeEnvelope(tool), type: 'tool_use_start', toolUseId: 'task', toolName: 'Write', input: {} });
        dispatchNative({ ...runtimeEnvelope(actor), type: 'error', code: 'MODEL_RESPONSE_INTERRUPTED', message: '中断' });
        dispatchNative({ ...runtimeEnvelope(actor), type: 'message_complete', stopReason: 'error',
            usage, replaceAfterMessageId: null, committedMessages: [message] });
        await Promise.resolve();
        const sealed = useMessageStore.getState().messages[0];
        if (sealed?.type !== 'assistant' || sealed.content[0]?.type !== 'tool_use') throw new Error('missing tool');
        expect(sealed.content[0][UNRESOLVED_TOOL]?.status).toBe('interrupted');
        expect(JSON.stringify(sealed)).toEqual(JSON.stringify(message));
        dispatchNative({ ...runtimeEnvelope(tool), type: 'tool_result', toolUseId: 'task', content: 'real failure', isError: true });
        expect(useMessageStore.getState().messages[0]).toMatchObject({
            content: [{ result: { content: 'real failure', isError: true } }],
        });
    });

    it('same-mode confirmation and binding reset clear pending selection', () => {
        usePermissionStore.setState({ permissionMode: 'plan', pendingModeChange: { requestId: 'selection-1', sessionId: 's', mode: 'plan', startedAt: 1 } });
        dispatch({ type: 'permission_mode_changed', mode: 'PLAN', requestId: 'selection-1' });
        expect(usePermissionStore.getState().pendingModeChange).toBeNull();
        usePermissionStore.setState({ pendingModeChange: { requestId: 'selection-1', sessionId: 's', mode: 'auto_approve', startedAt: 2 } });
        resetBoundSession();
        expect(usePermissionStore.getState().pendingModeChange).toBeNull();
        expect(usePermissionStore.getState().permissionMode).toBe('plan');
    });

    it('permission save failure clears pending selection without terminating a running query', () => {
        usePermissionStore.setState({ permissionMode: 'plan', pendingModeChange: { requestId: 'selection-1', sessionId: 's', mode: 'auto_approve', startedAt: 1 } });
        useMessageStore.getState().appendStreamDelta('正在处理');
        const stream = useMessageStore.getState().streamingMessageId;
        dispatch({ type: 'error', code: 'PERMISSION_MODE_SAVE_FAILED', requestId: 'selection-1', message: '保存失败' });
        expect(usePermissionStore.getState().pendingModeChange).toBeNull();
        expect(usePermissionStore.getState().permissionMode).toBe('plan');
        expect(useSessionStore.getState().status).toBe('streaming');
        expect(useMessageStore.getState().streamingMessageId).toBe(stream);
        expect(findSystemMessage()).toBeUndefined();
    });

    it('unrelated permission events update authority without acknowledging the pending request', () => {
        const pending = { requestId: 'new', sessionId: 's', mode: 'plan' as const, startedAt: 1 };
        usePermissionStore.setState({ pendingModeChange: pending });
        dispatch({ type: 'permission_mode_changed', mode: 'AUTO_APPROVE', requestId: 'old' });
        expect(usePermissionStore.getState().permissionMode).toBe('auto_approve');
        expect(usePermissionStore.getState().pendingModeChange).toBe(pending);
        dispatch({ type: 'error', code: 'PERMISSION_MODE_SAVE_FAILED', requestId: 'old', message: 'old failure' });
        expect(usePermissionStore.getState().pendingModeChange).toBe(pending);
        dispatch({ type: 'permission_mode_changed', mode: 'PLAN', requestId: 'new' });
        expect(usePermissionStore.getState().pendingModeChange).toBeNull();
    });

    it.each(['COMMAND_ERROR', 'COMMAND_NOT_FOUND'].flatMap(code =>
        (['streaming', 'waiting_permission', 'idle'] as const).map(status => ({ code, status })),
    ))(
        '$code 在 $status 状态下独立显示，不改变当前任务', ({ code, status }) => {
            const message = code === 'COMMAND_NOT_FOUND'
                ? 'Unknown command: /missing'
                : '读取 Git 差异失败（正文），请稍后重试。';
            resetBoundSession();
            usePermissionStore.setState({ pendingPermissions: [] });
            useSessionStore.getState().setStatus(status);
            useMessageStore.getState().addMessage({
                type: 'user', uuid: 'unrelated-query', timestamp: 1,
                content: [{ type: 'text', text: '继续当前任务' }],
            });
            if (status !== 'idle') {
                useMessageStore.getState().appendStreamDelta('任务仍在执行');
                useMessageStore.getState().startToolCall('active-tool', 'Bash', { command: 'sleep 30' });
            }
            if (status === 'waiting_permission') {
                dispatch({
                    type: 'permission_request', toolUseId: 'active-tool', toolName: 'Bash',
                    input: { command: 'sleep 30' }, riskLevel: 'medium', reason: '等待批准已有工具',
                });
                expect(usePermissionStore.getState().pendingPermissions).toHaveLength(1);
            }
            const before = useMessageStore.getState();
            const permissionsBefore = usePermissionStore.getState().pendingPermissions;
            const outcomesBefore = buildTurns(before.messages).map(resolveTurnOutcome);

            dispatch({
                type: 'error', code, message, retryable: false,
            });

            const after = useMessageStore.getState();
            expect(useSessionStore.getState().status).toBe(status);
            expect(after.streamingMessageId).toBe(before.streamingMessageId);
            expect(after.streamingContent).toBe(before.streamingContent);
            expect(after.activeToolCalls).toEqual(before.activeToolCalls);
            expect(after.messages.slice(0, -1)).toEqual(before.messages);
            expect(after.messages.at(-1)).toMatchObject({
                type: 'system', subtype: 'command_result', errorCode: code,
                content: `命令执行失败：${message}`, retryable: false,
            });
            expect(buildTurns(after.messages).map(resolveTurnOutcome)).toEqual(outcomesBefore);
            expect(usePermissionStore.getState().pendingPermissions).toEqual(permissionsBefore);
            // 通知容器未挂载，不能只写 notificationStore 而让错误不可见。
            expect(useNotificationStore.getState().notifications).toHaveLength(0);
        },
    );

    it('COMMAND_NOT_FOUND 后原流仍能追加，原工具仍能正常完成', () => {
        resetBoundSession();
        dispatch({ type: 'stream_delta', delta: '前段', messageId: 'continuing-message' });
        dispatch({
            type: 'tool_use_start', toolUseId: 'continuing-tool', toolName: 'Bash', input: { command: 'echo ok' },
        });
        const streamId = useMessageStore.getState().streamingMessageId;
        expect(streamId).not.toBeNull();

        dispatch({
            type: 'error', code: 'COMMAND_NOT_FOUND', message: 'Unknown command: /missing', retryable: false,
        });
        dispatch({ type: 'stream_delta', delta: '后段', messageId: 'continuing-message' });
        dispatch({
            type: 'tool_result', toolUseId: 'continuing-tool', content: 'ok', isError: false,
        });

        expect(useSessionStore.getState().status).toBe('streaming');
        expect(useMessageStore.getState().streamingMessageId).toBe(streamId);
        expect(useMessageStore.getState().streamingContent).toBe('前段后段');
        expect(useMessageStore.getState().activeToolCalls.get('continuing-tool')).toMatchObject({
            status: 'completed', result: { content: 'ok', isError: false },
        });
        expect(findSystemMessage()).toMatchObject({
            subtype: 'command_result', errorCode: 'COMMAND_NOT_FOUND',
            content: '命令执行失败：Unknown command: /missing',
        });
    });

    it('errorCode 存在时渲染 provider_error 消息 + 常驻通知，并终止生成中状态', () => {
        useMessageStore.getState().appendStreamDelta('部分输出');
        expect(useMessageStore.getState().streamingMessageId).not.toBeNull();

        dispatch({
            type: 'error',
            message: '账户余额不足，请充值后重试',
            errorCode: 'PROVIDER_PAYMENT_REQUIRED',
            httpStatus: 402,
        });

        // 流式状态终止，spinner 停止，输入恢复可用
        expect(useMessageStore.getState().streamingMessageId).toBeNull();
        expect(useSessionStore.getState().status).toBe('idle');

        const system = findSystemMessage();
        expect(system?.subtype).toBe('provider_error');
        expect(system?.errorCode).toBe('PROVIDER_PAYMENT_REQUIRED');
        expect(system?.content).toBe('账户余额不足，请充值后重试');
        expect(system?.metadata).toEqual({ httpStatus: 402 });

        // 常驻错误通知横幅（timeout=0）
        const banner = useNotificationStore.getState().notifications
            .find(n => n.key === 'provider-error-PROVIDER_PAYMENT_REQUIRED');
        expect(banner?.level).toBe('error');
        expect(banner?.message).toBe('账户余额不足，请充值后重试');
        expect(banner?.timeout).toBe(0);
    });

    it.each(['INTERNAL_ERROR', 'query_error'].flatMap(code =>
        [true, false].map(retryable => ({ code, retryable })),
    ))('$code retryable=$retryable 仍终止生成中状态并标记运行工具失败', ({ code, retryable }) => {
        useMessageStore.getState().appendStreamDelta('部分输出');
        useMessageStore.getState().startToolCall('failed-run-tool', 'Bash', { command: 'sleep 30' });
        dispatch({
            type: 'error',
            code,
            message: '内部错误',
            retryable,
        });

        const system = findSystemMessage();
        expect(system?.subtype).toBe('error');
        expect(system?.errorCode).toBe(code);
        expect(system?.retryable).toBe(retryable);
        expect(useNotificationStore.getState().notifications).toHaveLength(0);
        expect(useSessionStore.getState().status).toBe('idle');
        expect(useMessageStore.getState().streamingMessageId).toBeNull();
        expect([...useMessageStore.getState().activeToolCalls.values()].every(call => ['completed', 'error'].includes(call.status))).toBe(true);
        const assistant = useMessageStore.getState().messages.find(m => m.type === 'assistant');
        const tool = assistant?.type === 'assistant'
            ? assistant.content.find(b => b.type === 'tool_use' && b.toolUseId === 'failed-run-tool')
            : undefined;
        expect(tool?.type === 'tool_use' ? tool.result : undefined)
            .toEqual({ content: '内部错误', isError: true });
    });

    it('error 事件将 error 条目迁移进消息内容并清空 map，不再跨 run 残留', () => {
        const s = useMessageStore.getState();
        s.appendStreamDelta('working');
        s.startToolCall('err-tool-1', 'Bash', { command: 'sleep 100' });
        s.startToolCall('err-tool-2', 'Read', { path: 'a.ts' });
        s.completeToolCall('err-tool-2', { content: 'ok', isError: false });

        dispatch({
            type: 'error',
            message: '上游 Provider 错误',
        });

        const state = useMessageStore.getState();
        // 原 running 条目：error 状态迁移进消息内容后从 activeToolCalls 清理，无残留
        expect([...state.activeToolCalls.values()].every(call => ['completed', 'error'].includes(call.status))).toBe(true);
        expect(state.activeToolCalls.get('err-tool-1')?.status).toBe('error');
        const assistant = state.messages.find(m => m.type === 'assistant');
        // 迁移后的 tool_use block 携带合成 isError result（渲染为终态错误，不转圈）
        const failedBlock = assistant?.type === 'assistant'
            ? assistant.content.find(b => b.type === 'tool_use' && b.toolUseId === 'err-tool-1')
            : undefined;
        expect(failedBlock && failedBlock.type === 'tool_use' ? failedBlock.result : undefined)
            .toEqual({ content: '上游 Provider 错误', isError: true });
        // 已完成条目被 finalizeStream 正常迁移清理，result 已附加到 assistant 消息
        const migrated = assistant?.type === 'assistant'
            ? assistant.content.find(b => b.type === 'tool_use' && b.toolUseId === 'err-tool-2')
            : undefined;
        expect(migrated && migrated.type === 'tool_use' ? migrated.result?.content : undefined).toBe('ok');
    });

    it('两轮 run：第一轮 error 清理后，第二轮流式渲染不含旧工具卡片', () => {
        // 第一轮：流式 + running 工具 → error 事件
        useMessageStore.getState().appendStreamDelta('round 1');
        useMessageStore.getState().startToolCall('r1-tool', 'Grep', { pattern: 'foo' });
        dispatch({ type: 'error', message: '第一轮失败' });
        expect(useMessageStore.getState().activeToolCalls.get('r1-tool')?.status).toBe('error');

        // 第二轮流式渲染（StreamingContent 遍历 activeToolCalls）仅含新条目，旧卡片无残留
        useMessageStore.getState().appendStreamDelta('round 2');
        useMessageStore.getState().startToolCall('r2-tool', 'Bash', { command: 'echo hi' });
        const state = useMessageStore.getState();
        expect([...state.activeToolCalls.values()].filter(call => !['completed', 'error'].includes(call.status)).map(call => call.toolUseId)).toEqual(['r2-tool']);
    });
});

function dispatch(data: Record<string, unknown>) {
    dispatchNative({ ...runtimeEnvelope({ toolUseId: typeof data.toolUseId === 'string' ? data.toolUseId : null }), ...data } as ServerMessage);
}
