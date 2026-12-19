import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { useMessageStore } from '@/store/messageStore';
import { useSessionStore } from '@/store/sessionStore';
import { usePermissionStore } from '@/store/permissionStore';
import { useBridgeStore } from '@/store/bridgeStore';
import { useRunStore } from '@/store/runStore';
import { useTaskStore } from '@/store/taskStore';
import { useNotificationStore } from '@/store/notificationStore';
import { streamingStore } from '@/hooks/useStreamingText';
import type { Message, ToolCallState } from '@/types';
import type { SpiderSignal } from './types';
import { createSpiderRuntimeAdapter } from './runtimeAdapter';
import * as runtimeState from '../runtime/state';

const binding = vi.hoisted(() => ({ ready: true, listeners: new Set<() => void>() }));
vi.mock('@/api/dispatch', () => ({
    isSessionBindingReady: () => binding.ready,
    subscribeSessionBinding: (listener: () => void) => {
        binding.listeners.add(listener);
        return () => { binding.listeners.delete(listener); };
    },
}));

// Fields match RunEnvelopeView + RunEventView returned by the Rust service.
const run = (id: string, status = 'running', cleanupStatus = 'notRequired', version = 0) => ({
    id, taskId: `task-${id}`, status, cleanupStatus, version, sessionId: 's1', parentRunId: null as string | null,
});
const event = (seq: number, type: string, toolUseId = 't1', data: unknown = {}, runId = 'r1') => ({
    id: 1000 + seq, runId, seq, eventType: type, ts: 1,
    eventData: JSON.stringify({ schemaVersion: type === 'ws_tool_result' ? 4 : 2, entityId: runId, toolUseId, data }),
});
const result = (seq: number, id = 't1', isError = false, runId = 'r1') => event(seq, 'ws_tool_result', id,
    { type: 'tool_result', toolUseId: id, result: { content: 'private result', isError } }, runId);
const response = (data: unknown, status = 200) => ({ ok: status >= 200 && status < 300, status, json: async () => data });
const page = (entries: ReturnType<typeof event>[], hasMore = false) => ({ events: entries, nextSeq: entries.at(-1)?.seq ?? 0, hasMore });
let cleanup: (() => void) | undefined;
let signals: SpiderSignal[];
let fetchMock: ReturnType<typeof vi.fn>;
let roots: ReturnType<typeof run>[];
let events: ReturnType<typeof event>[];
const toolPhases = (id = 't1') => signals.filter(s => s.toolUseId === id).map(s => s.phase);
const tick = async (ms = 0) => { await vi.advanceTimersByTimeAsync(ms); };
function start() { cleanup = createSpiderRuntimeAdapter(signal => signals.push(signal)).dispose; }
async function live() {
    start(); await tick();
    useSessionStore.setState({ status: 'streaming' });
    roots = [run('r1')];
    await tick(1000);
}
function setTool(isError?: boolean, id = 't1', runId = 'r1') {
    const key = `sourceRun:${runId}\u0000${id}`;
    useMessageStore.setState({ activeToolCalls: new Map([[key, {
        toolUseId: id, runtimePartitionKey: `sourceRun:${runId}`, toolName: 'Read',
        input: { secret: 'do not copy' }, status: isError === undefined ? 'running' : isError ? 'error' : 'completed',
        startTime: Date.now(), ...(isError !== undefined ? { result: { isError, content: 'do not copy result' } } : {}),
    }]]) });
}

beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-10-12T00:00:00Z'));
    binding.ready = true; binding.listeners.clear();
    Object.defineProperty(document, 'visibilityState', { value: 'visible', configurable: true });
    useSessionStore.setState({ sessionId: 's1', status: 'idle', isAborted: false });
    useMessageStore.getState().clearMessages();
    usePermissionStore.setState({ pendingPermissions: [] });
    useBridgeStore.setState({ bridgeStatus: 'connected' });
    useRunStore.setState({ recoverySnapshots: new Map(), recoveryEventSeq: new Map() });
    useTaskStore.setState({ tasks: new Map() });
    useNotificationStore.setState({ notifications: [], cancellationNotices: {} });
    streamingStore.clear(); signals = []; roots = []; events = [];
    fetchMock = vi.fn(async (url: string) => {
        if (url.includes('/session/')) return response(roots);
        const parsed = new URL(url, 'http://local');
        const id = decodeURIComponent(parsed.pathname.split('/')[3]);
        const after = Number(parsed.searchParams.get('afterSeq'));
        return response(page(events.filter(e => e.runId === id && e.seq > after)));
    });
    vi.stubGlobal('fetch', fetchMock);
});
afterEach(() => { cleanup?.(); cleanup = undefined; vi.restoreAllMocks(); vi.unstubAllGlobals(); vi.useRealTimers(); });

describe('read-only Rust runtime observer', () => {
    it('prepares from an owned live call, executes only after admission, and deduplicates the nested result', async () => {
        await live(); setTool();
        expect(toolPhases()).toEqual(['preparing']);
        events = [event(1, 'tool_started')]; await tick(1000);
        expect(toolPhases()).toEqual(['preparing', 'executing']);
        setTool(false); events.push(result(2)); await tick(1000);
        expect(toolPhases()).toEqual(['preparing', 'executing', 'succeeded']);
        expect(JSON.stringify(signals)).not.toMatch(/secret|private result|do not copy|toolName|input|content/);
        expect(fetchMock.mock.calls.every(([, options]) => (options as RequestInit).headers?.['X-Session-Id' as keyof HeadersInit] === 's1')).toBe(true);
    });

    it('keeps result-first tools terminal and rejects duplicate/out-of-order starts', async () => {
        await live(); setTool(); setTool(true);
        events = [result(2, 't1', true), event(1, 'tool_started')]; await tick(1000);
        fetchMock.mockImplementation(async (url: string) => response(url.includes('/session/') ? roots : page(events)));
        await tick(2000);
        expect(toolPhases()).toEqual(['preparing', 'failed']);
    });

    it('does not project unowned history, another Run or child tools into the current root', async () => {
        const history: Message = { type: 'assistant', uuid: 'old', timestamp: 1, stopReason: '',
            usage: { inputTokens: 0, outputTokens: 0, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 },
            content: [{ type: 'tool_use', toolUseId: 't1', toolName: 'Read', input: {}, result: { content: '', isError: false } }] };
        useMessageStore.setState({ messages: [history] });
        await live(); setTool(false, 't1', 'child');
        roots = [{ ...run('child'), parentRunId: 'r1' }, { ...run('foreign'), sessionId: 'other' }, run('r1')];
        events = [result(1, 'child-tool', false, 'child'), event(2, 'tool_started')];
        await tick(1000);
        expect(toolPhases()).toEqual(['executing']);
        expect(toolPhases('child-tool')).toEqual([]);
        expect(signals.filter(s => s.toolUseId).every(s => s.runId === 'r1' && s.sessionId === 's1')).toBe(true);
    });

    it('projects only changed owned call objects and never scans history on stream writes', async () => {
        await live();
        const calls = new Map<string, ToolCallState>(Array.from({ length: 30 }, (_, i) => [
            `sourceRun:r1\u0000active-${i}`, { toolUseId: `active-${i}`, runtimePartitionKey: 'sourceRun:r1', toolName: 'Read', input: {}, status: 'running', startTime: 1 },
        ]));
        const phaseReads = vi.spyOn(runtimeState, 'resultPhase');
        useMessageStore.setState({ activeToolCalls: calls });
        expect(phaseReads).toHaveBeenCalledTimes(30); phaseReads.mockClear();
        useMessageStore.getState().updateToolCallProgress('active-17', 'reading', 'sourceRun:r1');
        expect(phaseReads).toHaveBeenCalledTimes(1);
        for (let i = 0; i < 100; i++) useMessageStore.getState().appendThinkingDelta('x');
        expect(phaseReads).toHaveBeenCalledTimes(1);
        useMessageStore.getState().completeToolCall('active-17', { content: 'done', isError: false }, 'sourceRun:r1');
        expect(toolPhases('active-17')).toEqual(['preparing', 'succeeded']);
    });

    it('uses its own local seq rather than the recovery global event ID', async () => {
        roots = [run('r1')]; useSessionStore.setState({ status: 'streaming' });
        useRunStore.getState().replaceRecoverySnapshot('r1', { ...roots[0] }, 987654);
        events = [event(1, 'tool_started'), result(2)];
        start(); await tick();
        expect(fetchMock.mock.calls.some(([url]) => String(url).includes('afterSeq=0'))).toBe(true);
        expect(fetchMock.mock.calls.some(([url]) => String(url).includes('afterSeq=987654'))).toBe(false);
        expect(toolPhases()).toEqual([]);
        events.push(event(3, 'tool_started', 'new')); await tick(1000);
        expect(toolPhases('new')).toEqual(['executing']);
    });

    it('silently rebases current-root recovery and aborts its stale in-flight result', async () => {
        await live();
        let finish!: (value: ReturnType<typeof response>) => void;
        fetchMock.mockImplementationOnce(async () => response(roots));
        fetchMock.mockImplementationOnce(() => new Promise(resolve => { finish = resolve; }));
        await tick(1000);
        const signal = fetchMock.mock.calls.at(-1)![1].signal;
        events = [result(1)];
        useRunStore.getState().replaceRecoverySnapshot('r1', { ...roots[0] }, 9000);
        expect(signal.aborted).toBe(true);
        finish(response(page([event(1, 'tool_started')]))); await tick(1);
        expect(toolPhases()).toEqual([]);
        events.push(event(2, 'tool_started', 'after')); await tick(1000);
        expect(toolPhases('after')).toEqual(['executing']);
    });

    it('does not reset the root for another Run recovery update', async () => {
        await live(); events = [event(1, 'tool_started')]; await tick(1000);
        const count = signals.length;
        useRunStore.getState().replaceRecoverySnapshot('child', { id: 'child', sessionId: 's1', parentRunId: 'r1' }, 7000);
        expect(signals).toHaveLength(count);
        events.push(result(2)); await tick(1000);
        expect(toolPhases()).toEqual(['executing', 'succeeded']);
    });

    it('quietly drains multi-page initial history and retains that baseline through a read failure', async () => {
        roots = [run('r1')]; useSessionStore.setState({ status: 'streaming' });
        let reads = 0;
        fetchMock.mockImplementation(async (url: string) => {
            if (url.includes('/session/')) return response(roots);
            const after = Number(new URL(url, 'http://local').searchParams.get('afterSeq'));
            if (reads++ === 1) throw new Error('temporary baseline failure');
            return response(page([after === 0 ? event(1, 'tool_started') : result(2)], after === 0));
        });
        start(); await tick(); await tick(2000);
        expect(toolPhases()).toEqual([]);
        fetchMock.mockImplementation(async (url: string) => response(url.includes('/session/') ? roots : page([event(3, 'tool_started', 'new')])));
        await tick(1000); expect(toolPhases('new')).toEqual(['executing']);
    });

    it('bounds each poll to four event pages and drains a large baseline without replay', async () => {
        roots = [run('r1')]; useSessionStore.setState({ status: 'streaming' });
        fetchMock.mockImplementation(async (url: string) => {
            if (url.includes('/session/')) return response(roots);
            const after = Number(new URL(url, 'http://local').searchParams.get('afterSeq'));
            return response(page([event(after + 1, 'tool_started', `old-${after}`)], after < 5));
        });
        start(); await tick();
        expect(fetchMock.mock.calls.filter(([url]) => String(url).includes('/events?'))).toHaveLength(4);
        expect(toolPhases('old-0')).toEqual([]);
        await tick(1000);
        expect(fetchMock.mock.calls.filter(([url]) => String(url).includes('/events?'))).toHaveLength(6);
        expect(signals.some(signal => signal.toolUseId)).toBe(false);
    });

    it('does not let stale Run snapshots or status events rewind the observed terminal facts', async () => {
        await live(); roots = [run('r1', 'completed', 'pending', 3)]; await tick(1000);
        roots = [run('r1', 'running', 'notRequired', 2)];
        events = [event(1, 'run_status_changed', '', { to: 'running' })]; await tick(1000);
        streamingStore.append('late'); streamingStore.flush(); await tick(300);
        expect(signals.at(-1)?.phase).toBe('reset');
        roots = [run('r1', 'completed', 'confirmed', 4)]; await tick(1000);
        expect(signals.at(-1)?.phase).toBe('complete');
    });

    it.each(['waitingInteraction', 'waitingDependencies'])('waits for %s without relying on the session status', async status => {
        await live(); roots = [run('r1', status, 'notRequired', 1)]; await tick(1000);
        expect(signals.at(-1)?.phase).toBe('waiting');
        streamingStore.append('x'); streamingStore.flush(); await tick(300);
        expect(signals.at(-1)?.phase).toBe('waiting');
        roots = [run('r1', 'running', 'notRequired', 2)]; await tick(1000);
        expect(signals.at(-1)?.phase).toBe('preparing');
    });

    it.each(['waitingInteraction', 'waitingDependencies'])('suppresses admitted execution pulses while %s', async status => {
        await live(); roots = [run('r1', status, 'notRequired', 1)];
        events = [event(1, 'tool_started')]; await tick(1000);
        expect(toolPhases()).toEqual([]);
        expect(signals.at(-1)?.phase).toBe('waiting');
        roots = [run('r1', 'running', 'notRequired', 2)];
        events.push(event(2, 'tool_started', 'fresh')); await tick(1000);
        expect(toolPhases()).toEqual([]);
        expect(toolPhases('fresh')).toEqual(['executing']);
    });

    it('preserves a live approval despite delayed running snapshots', async () => {
        await live(); usePermissionStore.setState({ pendingPermissions: [{ toolUseId: 'approval', toolName: 'Write' }] as never });
        await tick(1000); expect(signals.at(-1)?.phase).toBe('waiting');
        streamingStore.append('x'); streamingStore.flush(); await tick(300);
        expect(signals.at(-1)?.phase).toBe('waiting');
        usePermissionStore.setState({ pendingPermissions: [] }); expect(signals.at(-1)?.phase).toBe('preparing');
    });

    it.each(['partial', 'needsAttention'] as const)('never reports complete when the root Task is %s', async runtimeStatus => {
        await live();
        useTaskStore.setState({ tasks: new Map([['task-r1', { taskId: 'task-r1', status: 'completed', runtimeStatus, createdAt: 1 }]]) });
        roots = [run('r1', 'completed', 'confirmed', 1)]; await tick(1000);
        expect(signals.some(s => s.phase === 'complete')).toBe(false);
        expect(signals.at(-1)?.phase).toBe('failed');
    });

    it('reads durable partial Task results even when the TaskStore has no root node', async () => {
        await live();
        events = [{ ...event(1, 'task_result_available', ''), eventData: JSON.stringify({
            protocolVersion: 4, taskId: 'task-r1', runId: 'r1', resultVersion: 1, resultStatus: 'partial', partial: true,
        }) }];
        roots = [run('r1', 'completed', 'confirmed', 1)]; await tick(1000);
        expect(signals.some(s => s.phase === 'complete')).toBe(false);
        expect(signals.at(-1)?.phase).toBe('failed');
    });

    it('does not mistake a child needsAttention for the completed root task', async () => {
        await live();
        useTaskStore.setState({ tasks: new Map([['task-child', { taskId: 'task-child', parentTaskId: 'task-r1', status: 'failed', runtimeStatus: 'needsAttention', createdAt: 1 }]]) });
        roots = [run('r1', 'completed', 'confirmed', 1)]; await tick(1000);
        expect(signals.at(-1)?.phase).toBe('complete');
    });

    it('keeps pending cleanup neutral and emits success only once cleanup is confirmed', async () => {
        await live(); roots = [run('r1', 'completed', 'pending', 1)]; await tick(1000);
        expect(signals.at(-1)?.phase).toBe('reset');
        expect(signals.some(s => s.phase === 'complete')).toBe(false);
        roots = [run('r1', 'completed', 'confirmed', 2)]; await tick(1000);
        expect(signals.filter(s => s.phase === 'complete')).toHaveLength(1);
        setTool(false, 'late'); events.push(event(1, 'tool_started', 'late'));
        const count = fetchMock.mock.calls.length; await tick(5000);
        expect(fetchMock).toHaveBeenCalledTimes(count);
        expect(toolPhases('late')).toEqual([]);
    });

    it('uses cancellation notices even after dismissal and requires a confirmed authoritative outcome', async () => {
        await live();
        useNotificationStore.getState().addCancellationNotice('s1', 'r1', { key: 'cancellation-pending:r1', level: 'warning', message: 'pending' });
        useNotificationStore.getState().removeNotification('cancellation-pending:r1');
        useSessionStore.setState({ status: 'idle', isAborted: true });
        roots = [run('r1', 'completed', 'confirmed', 1)]; await tick(1000);
        expect(signals.some(s => s.phase === 'complete' || s.phase === 'cancelled')).toBe(false);
        roots = [run('r1', 'cancelled', 'confirmed', 2)];
        useNotificationStore.getState().forgetCancellationNotice('s1', 'r1'); await tick(1);
        expect(signals.at(-1)?.phase).toBe('cancelled');
    });

    it.each([['failed', 'confirmed'], ['interrupted', 'pending'], ['completed', 'unconfirmed']])('keeps %s/%s visible despite a pending cancellation notice', async (status, cleanupStatus) => {
        await live();
        useNotificationStore.getState().addCancellationNotice('s1', 'r1', { key: 'cancellation-pending:r1', level: 'warning', message: 'pending' });
        roots = [run('r1', status, cleanupStatus, 1)]; await tick(1000);
        expect(signals.at(-1)?.phase).toBe('failed');
        expect(signals.some(signal => signal.phase === 'complete' || signal.phase === 'cancelled')).toBe(false);
    });

    it('maps interrupted to failure, never user cancellation', async () => {
        await live(); roots = [run('r1', 'interrupted', 'confirmed', 1)]; await tick(1000);
        expect(signals.at(-1)?.phase).toBe('failed');
        expect(signals.some(s => s.phase === 'cancelled')).toBe(false);
    });

    it('treats terminal history as silent and resets tool identity for a genuinely new root', async () => {
        roots = [run('old', 'completed', 'confirmed')]; start(); await tick();
        expect(signals.map(s => s.phase)).toEqual(['reset']);
        useSessionStore.setState({ status: 'streaming' }); roots = [run('r1'), run('old', 'completed', 'confirmed')];
        events = [result(1)]; await tick(1000);
        roots = [run('r1', 'completed', 'confirmed', 1)]; await tick(1000);
        useSessionStore.setState({ status: 'idle' }); useSessionStore.setState({ status: 'streaming' });
        roots = [run('r2'), ...roots]; events.push(event(1, 'tool_started', 't1', {}, 'r2')); await tick(1000);
        expect(toolPhases()).toEqual(['succeeded', 'executing']);
        expect(signals.filter(s => s.toolUseId).map(s => s.runId)).toEqual(['r1', 'r2']);
    });

    it('keeps a pruned Run static after 409 until a valid rebind and never resends Query', async () => {
        await live();
        fetchMock.mockImplementation(async (url: string) => response(url.includes('/session/') ? roots : { code: 'RUNTIME_CURSOR_EXPIRED', message: 'fetch snapshot' }, url.includes('/session/') ? 200 : 409));
        await tick(1000); const reads = fetchMock.mock.calls.filter(([url]) => String(url).includes('/events?')).length;
        setTool(false); await tick(4000);
        expect(fetchMock.mock.calls.filter(([url]) => String(url).includes('/events?'))).toHaveLength(reads);
        expect(toolPhases()).toEqual([]);
        binding.ready = false; binding.listeners.forEach(fn => fn());
        binding.ready = true; binding.listeners.forEach(fn => fn());
        fetchMock.mockImplementation(async (url: string) => response(url.includes('/session/') ? roots : page([result(1)])));
        await tick(); expect(toolPhases()).toEqual([]);
        expect(fetchMock.mock.calls.every(([url, options]) => String(url).startsWith('/api/runs/') && !(options as RequestInit).method)).toBe(true);
    });

    it('observes a new root after the old Run cursor expired', async () => {
        await live();
        fetchMock.mockImplementation(async (url: string) => url.includes('/session/') ? response(roots)
            : url.includes('/r1/') ? response({ code: 'RUNTIME_CURSOR_EXPIRED' }, 409) : response(page([event(1, 'tool_started', 'new', {}, 'r2')])));
        await tick(1000); roots = [run('r2'), run('r1')]; await tick(1000);
        expect(toolPhases('new')).toEqual(['executing']);
    });

    it('ignores stale session responses and never overlaps fetch chains', async () => {
        let finish!: (value: ReturnType<typeof response>) => void;
        fetchMock.mockImplementationOnce(() => new Promise(resolve => { finish = resolve; }));
        start(); await tick();
        const controller = fetchMock.mock.calls[0][1].signal;
        useSessionStore.setState({ sessionId: 's2', status: 'streaming' }); await tick(1000);
        expect(controller.aborted).toBe(true); expect(fetchMock).toHaveBeenCalledTimes(1);
        finish(response([run('r1')])); await tick(1);
        expect(fetchMock).toHaveBeenCalledTimes(2);
        expect(fetchMock.mock.calls[1][0]).toContain('/session/s2');
        expect(toolPhases()).toEqual([]);
    });

    it('pauses for binding/disconnection/hidden pages and disposes timers and subscriptions', async () => {
        await live(); binding.ready = false; binding.listeners.forEach(fn => fn());
        const count = fetchMock.mock.calls.length; await tick(3000); expect(fetchMock).toHaveBeenCalledTimes(count);
        useBridgeStore.setState({ bridgeStatus: 'disconnected' }); expect(signals.at(-1)?.phase).toBe('disconnected');
        binding.ready = true; useBridgeStore.setState({ bridgeStatus: 'connected' }); await tick();
        Object.defineProperty(document, 'visibilityState', { value: 'hidden', configurable: true }); document.dispatchEvent(new Event('visibilitychange'));
        const hiddenCount = fetchMock.mock.calls.length; await tick(5000); expect(fetchMock).toHaveBeenCalledTimes(hiddenCount);
        Object.defineProperty(document, 'visibilityState', { value: 'visible', configurable: true }); document.dispatchEvent(new Event('visibilitychange')); await tick();
        expect(fetchMock.mock.calls.length).toBeGreaterThan(hiddenCount);
        cleanup?.(); cleanup = undefined; const settled = fetchMock.mock.calls.length;
        setTool(); await tick(3000); expect(fetchMock).toHaveBeenCalledTimes(settled); expect(binding.listeners.size).toBe(0);
    });

    it('throttles stream pulses while frequent store writes cannot starve polling', async () => {
        await live(); const begin = fetchMock.mock.calls.length;
        for (let i = 0; i < 30; i++) {
            useMessageStore.getState().appendStreamDelta('x', 'sourceRun:r1');
            await tick(50);
        }
        expect(signals.some(s => s.phase === 'streaming' && s.runId === 'r1')).toBe(true);
        expect(signals.filter(s => s.phase === 'streaming').length).toBeLessThanOrEqual(7);
        expect(fetchMock.mock.calls.length).toBeGreaterThan(begin);
    });

    it.each(['sourceRun:r1', 'run:r1'])('only pulses for new increments in %s and drops a sealed segment timer', async key => {
        const store = useMessageStore.getState();
        store.appendStreamDelta('history', key);
        await live();
        const pulses = () => signals.filter(s => s.phase === 'streaming');
        store.appendStreamDelta('child', 'sourceRun:child');
        store.appendThinkingDelta('elsewhere', 'run:r2');
        await tick(300);
        expect(pulses()).toHaveLength(0);
        store.appendThinkingDelta('thought', key);
        await tick();
        expect(pulses()).toHaveLength(1);
        store.appendStreamDelta('answer', key);
        store.finalizeAssistantSegment(key);
        await tick(300);
        expect(pulses()).toHaveLength(1);
        store.appendStreamDelta('new answer', key);
        await tick();
        expect(pulses()).toHaveLength(2);
        expect(pulses().every(s => s.runId === 'r1' && s.sessionId === 's1')).toBe(true);
    });

    it('does not accelerate polling for child progress or unrelated cancellation notices', async () => {
        await live(); const before = fetchMock.mock.calls.length;
        for (let i = 0; i < 30; i++) {
            useTaskStore.setState({ tasks: new Map([['child', { taskId: 'child', parentTaskId: 'task-r1', status: 'running', progress: i, createdAt: 1 }]]) });
            useNotificationStore.getState().addCancellationNotice('s1', 'child', { key: 'cancellation-pending:child', level: 'warning', message: 'pending' });
            await tick(10);
        }
        expect(fetchMock).toHaveBeenCalledTimes(before);
        await tick(700);
        expect(fetchMock.mock.calls.length).toBe(before + 2);
    });

    it('backs off network failures and blocks inaccessible event reads', async () => {
        fetchMock.mockRejectedValueOnce(new Error('offline')); useSessionStore.setState({ status: 'streaming' });
        start(); await tick(); await tick(1999); expect(fetchMock).toHaveBeenCalledTimes(1);
        await tick(1); expect(fetchMock).toHaveBeenCalledTimes(2);
        roots = [run('r1')]; fetchMock.mockImplementation(async (url: string) => response(url.includes('/session/') ? roots : {}, url.includes('/events?') ? 403 : 200));
        await tick(5000);
        expect(fetchMock.mock.calls.filter(([url]) => String(url).includes('/events?'))).toHaveLength(1);
        expect(signals.some(s => s.phase === 'failed')).toBe(false);
    });

    it('retries a final failed event read before emitting the single terminal signal', async () => {
        await live(); events = [event(1, 'tool_started')]; await tick(1000);
        roots = [run('r1', 'completed', 'confirmed', 1)]; useSessionStore.setState({ status: 'idle' });
        let reads = 0;
        fetchMock.mockImplementation(async (url: string) => {
            if (url.includes('/session/')) return response(roots);
            if (reads++ < 2) throw new Error('temporary event read failure');
            return response(page([result(2)]));
        });
        await tick(7000);
        expect(reads).toBe(3); expect(toolPhases()).toEqual(['executing', 'succeeded']);
        expect(signals.filter(s => s.phase === 'complete')).toHaveLength(1);
    });
});
