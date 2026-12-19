import { describe, expect, it } from 'vitest';
import { parseRunToolEvent, parseRunTaskStatus, resultPhase, runStatusPhase, SpiderToolState } from './runtimeState';

const event = (eventType: string, data: unknown, schemaVersion = 2) => ({
    runId: 'run', seq: 4, eventType,
    eventData: JSON.stringify({ schemaVersion, entityId: 'run', toolUseId: 'call', data }),
});

describe('visual Rust runtime truth', () => {
    it('keeps terminal identities and only refines generic failure into confirmed cancellation', () => {
        const state = new SpiderToolState();
        expect(state.accept('read-1', 'preparing')).toBe(true);
        expect(state.accept('read-1', 'succeeded')).toBe(true);
        expect(state.accept('read-1', 'executing', 'run')).toBe(false);
        expect(state.accept('read-1', 'failed', 'run')).toBe(false);
        expect(state.accept('read-1', 'succeeded', 'run')).toBe(false);
        expect(state.accept('read-2', 'failed')).toBe(true);
        expect(state.accept('read-2', 'cancelled', 'run')).toBe(true);
        expect(state.accept('read-2', 'executing', 'run')).toBe(false);
    });

    it('reads admitted schema-2 starts and the actual schema-4 nested Rust result', () => {
        expect(parseRunToolEvent(event('tool_started', { outcome: 'ALLOW', redactedSummary: 'private' })))
            .toEqual({ toolUseId: 'call', phase: 'executing' });
        expect(parseRunToolEvent(event('ws_tool_result', {
            type: 'tool_result', toolUseId: 'call', result: { content: 'private', isError: false },
        }, 4))).toEqual({ toolUseId: 'call', phase: 'succeeded' });
        expect(parseRunToolEvent(event('ws_tool_result', {
            result: { content: '', isError: true, metadata: { executionStatus: 'cancelled' } },
        }, 4))).toEqual({ toolUseId: 'call', phase: 'cancelled' });
        expect(parseRunToolEvent(event('tool_use_start', {}))).toBeNull();
        expect(parseRunToolEvent(event('ws_tool_result', { isError: false }, 4))).toBeNull();
        expect(parseRunToolEvent(event('ws_tool_result', { result: { isError: false } }, 2))).toBeNull();
    });

    it('validates identity, truncation and Verify diagnostic completion cleanup', () => {
        expect(parseRunToolEvent({ ...event('tool_started', {}), runId: 'other' })).toBeNull();
        expect(parseRunToolEvent(event('ws_tool_result', { toolUseId: 'other', result: { isError: false } }, 4))).toBeNull();
        expect(parseRunToolEvent(event('tool_started', { truncated: true }))).toBeNull();
        expect(parseRunToolEvent({ ...event('tool_started', {}), eventData: '{broken' })).toBeNull();
        expect(parseRunToolEvent(event('tool_finished', { ok: true, cleanupStatus: 'confirmed', source: 'verify_run_checks' })))
            .toEqual({ toolUseId: 'call', phase: 'succeeded' });
        expect(parseRunToolEvent(event('tool_finished', { ok: true, cleanupStatus: 'pending' }))).toBeNull();
        expect(parseRunToolEvent(event('tool_finished', { ok: true, cleanupStatus: 'unconfirmed' })))
            .toEqual({ toolUseId: 'call', phase: 'failed' });
        expect(parseRunToolEvent(event('tool_finished', { executionStatus: 'succeeded' }))).toBeNull();
    });

    it('does not invent result success for unknown statuses or pending cleanup', () => {
        expect(resultPhase({ content: 'done' })).toBeNull();
        expect(resultPhase({ isError: true })).toBe('failed');
        expect(resultPhase({ metadata: { executionStatus: 'cancelled' } })).toBe('cancelled');
        expect(resultPhase({ executionStatus: 'timed_out' })).toBe('failed');
        expect(resultPhase({ executionStatus: 'pending', isError: false })).toBeNull();
        expect(resultPhase({ executionStatus: 'succeeded', isError: true })).toBe('failed');
        expect(resultPhase({ isError: false, metadata: { cleanupStatus: 'pending' } })).toBeNull();
    });

    it.each([
        ['completed', 'confirmed', undefined, false, 'complete'],
        ['completed', 'notRequired', undefined, false, 'complete'],
        ['completed', undefined, undefined, false, null],
        ['completed', 'pending', undefined, false, null],
        ['completed', 'unconfirmed', undefined, false, 'failed'],
        ['completed', 'confirmed', 'partial', false, 'failed'],
        ['completed', 'confirmed', 'needsAttention', false, 'failed'],
        ['completed', 'confirmed', undefined, true, null],
        ['failed', 'pending', undefined, true, 'failed'],
        ['completed', 'unconfirmed', undefined, true, 'failed'],
        ['cancelled', 'confirmed', undefined, false, 'cancelled'],
        ['cancelled', 'pending', undefined, false, null],
        ['interrupted', 'confirmed', undefined, false, 'failed'],
        ['waitingInteraction', 'notRequired', undefined, false, 'waiting'],
        ['waitingDependencies', 'notRequired', undefined, false, 'waiting'],
        ['running', 'notRequired', undefined, false, null],
    ])('maps %s with cleanup=%s/task=%s/cancelPending=%s to %s', (status, cleanupStatus, taskStatus, cancellationPending, expected) => {
        expect(runStatusPhase(status as string, { cleanupStatus, taskStatus, cancellationPending: cancellationPending as boolean })).toBe(expected);
    });

    it('reads the bare task result event and rejects child or mismatched result identity', () => {
        const available = { ...event('task_result_available', {}), eventData: JSON.stringify({
            protocolVersion: 4, taskId: 'root-task', runId: 'run', resultStatus: 'partial', partial: true,
        }) };
        expect(parseRunTaskStatus(available, 'root-task')).toBe('partial');
        expect(parseRunTaskStatus(available, 'child-task')).toBeNull();
        expect(parseRunTaskStatus({ ...available, runId: 'other' }, 'root-task')).toBeNull();
        expect(parseRunTaskStatus(event('task_needs_attention', { protocolVersion: 4, taskId: 'root-task', runId: 'run' }), 'root-task')).toBe('needsAttention');
    });

    it('retains long-run terminal identities until the binding or Run changes', () => {
        const state = new SpiderToolState();
        for (let i = 0; i < 2300; i++) expect(state.accept(`tool-${i}`, 'succeeded')).toBe(true);
        for (let i = 0; i < 2300; i++) expect(state.accept(`tool-${i}`, 'succeeded')).toBe(false);
        state.clear();
        expect(state.accept('tool-0', 'preparing')).toBe(true);
    });
});
