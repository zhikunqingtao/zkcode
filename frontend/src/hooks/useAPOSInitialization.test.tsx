import { act, cleanup, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { dispatch, resetBoundSession } from '@/api/dispatch';
import { sendToServer } from '@/api/stompClient';
import { useActivityStore } from '@/store/activityStore';
import { useInsightStore } from '@/store/insightStore';
import { useMessageStore } from '@/store/messageStore';
import { usePermissionStore } from '@/store/permissionStore';
import { useSessionStore } from '@/store/sessionStore';
import { runtimeEnvelope } from '@/test/runtimeEnvelope';
import { useAPOSInitialization } from './useAPOSInitialization';

vi.mock('@/api/stompClient', () => ({ send: vi.fn(), sendToServer: vi.fn(() => true) }));

const actor = { runId: 'r', sourceRunId: 'r' };
const tool = { ...actor, toolUseId: 'write' };
const input = { file_path: 'unconfirmed.ts' };

function interruptWrite() {
    dispatch({ ...runtimeEnvelope(tool), type: 'tool_use_start', toolUseId: 'write', toolName: 'Write', input: {} });
    dispatch({ ...runtimeEnvelope(tool), type: 'tool_use_input', toolUseId: 'write', toolName: 'Write', input });
    dispatch({ ...runtimeEnvelope(actor), type: 'error', code: 'MODEL_RESPONSE_INTERRUPTED', message: '模型响应中断', retryable: false });
}

describe('APOS interrupted tool projections', () => {
    beforeEach(() => {
        vi.clearAllMocks();
        resetBoundSession();
        useActivityStore.getState().clearAll();
        useInsightStore.getState().clearAll();
        usePermissionStore.getState().clearPermissions();
        useMessageStore.getState().clearMessages();
        useSessionStore.setState({ sessionId: 's', status: 'streaming' });
        vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true, json: async () => ({
            signal: 'review_recommended', overallStatus: 'pass', signalReason: 'verified',
        }) }));
        renderHook(() => useAPOSInitialization());
    });

    afterEach(() => {
        cleanup();
        vi.unstubAllGlobals();
    });

    it('does not persist or verify an interruption, then processes a late receipt exactly once', async () => {
        act(interruptWrite);
        expect(useActivityStore.getState().activities.size).toBe(0);
        expect(sendToServer).not.toHaveBeenCalled();
        expect(fetch).not.toHaveBeenCalled();
        const receipt = { type: 'tool_result' as const, toolUseId: 'write', content: 'saved', isError: false };
        act(() => {
            dispatch({ ...runtimeEnvelope(tool), ...receipt });
            dispatch({ ...runtimeEnvelope(tool), ...receipt });
        });
        const activities = useActivityStore.getState().activities;
        expect(activities.size).toBe(1);
        expect(activities.get('tool:r:write')).toMatchObject({
            runId: 'r', status: 'completed', fileCount: 1, toolResult: { content: 'saved', isError: false },
        });
        expect(activities.get('tool:r:write')?.decision).toBeUndefined();
        expect(sendToServer).not.toHaveBeenCalled();
        expect(fetch).not.toHaveBeenCalled();
    });

    it('displays a low-risk assessment without submitting a human review', () => {
        act(() => {
            dispatch({ ...runtimeEnvelope(tool), type: 'tool_use_start', toolUseId: 'write', toolName: 'Read', input });
            dispatch({ ...runtimeEnvelope(tool), type: 'tool_result', toolUseId: 'write', content: 'ok', isError: false });
            useInsightStore.getState().addAssessment('tool:r:write', {
                deterministic: {
                    typeCheck: { passed: true, errorCount: 0 },
                    lint: { passed: true, errorCount: 0, warningCount: 0 },
                    tests: { passed: true, passedCount: 2, failedCount: 0 },
                },
                heuristic: {
                    affectedApiCount: 0, indirectImpactCount: 0, potentialImpactCount: 0,
                    hasHighConfidenceImpact: false, truncated: false, filesAffected: [],
                },
                signal: 'auto_approve', reason: 'clear',
            });
        });
        const row = useActivityStore.getState().activities.get('tool:r:write');
        expect(row?.insight?.verificationStatus).toBe('all_pass');
        expect(row?.decision).toBeUndefined();
        expect(fetch).not.toHaveBeenCalled();
    });

    it.each(['Read', 'Glob', 'Grep', 'GitStatus', 'GitDiff', 'GitLog'])('keeps %s paths read-only even on late input', toolName => {
        act(() => {
            dispatch({ ...runtimeEnvelope(tool), type: 'tool_use_start', toolUseId: 'write', toolName, input: {} });
            dispatch({ ...runtimeEnvelope(tool), type: 'tool_result', toolUseId: 'write', content: 'ok', isError: false });
            dispatch({ ...runtimeEnvelope(tool), type: 'tool_use_input', toolUseId: 'write', toolName, input });
        });
        expect(useActivityStore.getState().activities.get('tool:r:write')).toMatchObject({
            operationType: 'unknown', changedFiles: [], fileCount: 0,
        });
        expect(fetch).not.toHaveBeenCalled();
    });

    it('does not treat a failed edit as a file change or approved review', () => {
        act(() => {
            dispatch({ ...runtimeEnvelope(tool), type: 'tool_use_start', toolUseId: 'write', toolName: 'Edit', input });
            dispatch({ ...runtimeEnvelope(tool), type: 'tool_result', toolUseId: 'write', content: 'denied', isError: true });
            dispatch({ ...runtimeEnvelope(tool), type: 'tool_use_input', toolUseId: 'write', toolName: 'Edit', input });
        });
        const row = useActivityStore.getState().activities.get('tool:r:write');
        expect(row).toMatchObject({ status: 'error', changedFiles: [], fileCount: 0 });
        expect(row?.decision).toBeUndefined();
        expect(fetch).not.toHaveBeenCalled();
    });

    it('does not backfill an existing activity from input, an interruption, or a recovery snapshot', () => {
        const key = 'tool:r:write';
        act(() => {
            useActivityStore.getState().addActivity({
                id: key, sessionId: 's', operationType: 'file_create', summary: 'Write',
                status: 'running', timestamp: 1, fileCount: 0, changedFiles: [],
            });
            interruptWrite();
            dispatch({ ...runtimeEnvelope(tool), type: 'tool_use_input', toolUseId: 'write', toolName: 'Write', input });
            useMessageStore.getState().restoreSessionSnapshot([
                { type: 'assistant', uuid: 'assistant', timestamp: 1, stopReason: 'tool_use',
                    usage: { inputTokens: 1, outputTokens: 1, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 },
                    content: [{ type: 'tool_use', toolUseId: 'write', toolName: 'Write', input }] },
                { type: 'user', uuid: 'receipt', timestamp: 2,
                    content: [{ type: 'tool_result', toolUseId: 'write', content: 'saved', isError: false }] },
            ], []);
        });
        expect(useMessageStore.getState().messages[0]).toMatchObject({
            content: [{ type: 'tool_use', toolUseId: 'write', result: { content: 'saved', isError: false } }],
        });
        expect(useActivityStore.getState().activities.get(key)).toMatchObject({ changedFiles: [], fileCount: 0 });
        expect(useActivityStore.getState().activities.get(key)?.toolResult).toBeUndefined();
        expect(sendToServer).not.toHaveBeenCalled();
        expect(fetch).not.toHaveBeenCalled();
    });
});
