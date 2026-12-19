import { isSessionBindingReady, subscribeSessionBinding } from '@/api/dispatch';
import { streamingStore } from '@/hooks/useStreamingText';
import { useBridgeStore } from '@/store/bridgeStore';
import { belongsToRun, runStream, useMessageStore, type MessageStoreState } from '@/store/messageStore';
import { useNotificationStore } from '@/store/notificationStore';
import { usePermissionStore } from '@/store/permissionStore';
import { useRunStore } from '@/store/runStore';
import { useSessionStore } from '@/store/sessionStore';
import { useTaskStore } from '@/store/taskStore';
import type { VisualPhase, VisualSignal } from './types';
import { isTerminalRun, parseRunToolEvent, parseRunTaskStatus, record, resultPhase, runStatusPhase, VisualToolState } from './state';
import type { VisualRunEvent, ToolPhase } from './state';

interface RunView {
    id: string;
    taskId: string;
    sessionId: string;
    status: string;
    cleanupStatus: string;
    version: number;
}
interface CurrentRun extends RunView {
    cursor: number;
    terminalSeen: boolean;
    blocked: boolean;
    hydrating: boolean;
    neutral: boolean;
    taskStatus?: string;
}
class ObservationError extends Error {
    constructor(readonly status: number, readonly code?: string) {
        super(`Visual observation unavailable (${status})`);
    }
}
const POLL_MS = 1000;
const MAX_PAGES_PER_POLL = 4;

/** Read-only decoration. REST seq is Run-local; recoveryEventSeq is a global event ID. */
export function createVisualRuntimeObserver(emit: (signal: VisualSignal) => void): { dispose(): void } {
    let disposed = false;
    let generation = 0;
    let sessionId: string | null = null;
    let ready = false;
    let disconnected = false;
    let waiting = false;
    let previousStatus = useSessionStore.getState().status;
    let current: CurrentRun | null = null;
    let initialized = false;
    let discoveryBlocked = false;
    let awaitingRunUntil = 0;
    let tailPolls = 0;
    let failures = 0;
    let busy = false;
    let pollAgain = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    let pulseTimer: ReturnType<typeof setTimeout> | null = null;
    let request: AbortController | null = null;
    let lastPulse = 0;
    let lastStreamingText = streamingStore.getSnapshot();
    const knownRoots = new Set<string>();
    const toolState = new VisualToolState();
    let observedCalls: MessageStoreState['activeToolCalls'] | null = null;

    const signal = (phase: VisualPhase, toolUseId?: string, resetScope?: VisualSignal['resetScope']) => {
        if (disposed) return;
        try {
            emit({ phase, sessionId, ...(current ? { runId: current.id } : {}),
                ...(toolUseId ? { toolUseId } : {}), ...(resetScope ? { resetScope } : {}), at: Date.now() });
        } catch { /* A renderer must not interrupt a business-store subscription. */ }
    };
    const visible = () => document.visibilityState !== 'hidden';
    const canObserve = () => !disposed && ready && !!sessionId && visible() && !disconnected;
    const clearTimer = () => { if (timer !== null) clearTimeout(timer); timer = null; };
    const clearPulse = () => { if (pulseTimer !== null) clearTimeout(pulseTimer); pulseTimer = null; };
    const cancellationPending = () => !!current && !!sessionId
        && !!useNotificationStore.getState().cancellationNotices[`${sessionId}:${current.id}`];
    const tool = (id: string, phase: ToolPhase, quiet = false, source: 'store' | 'run' = 'store') => {
        if (!current || current.terminalSeen || current.blocked) return;
        const key = `${sessionId}\u0000${current.id}\u0000${id}`;
        const accepted = toolState.accept(key, phase, source);
        const waitingForRuntime = waiting || current.status === 'waitingInteraction' || current.status === 'waitingDependencies';
        if (accepted && !quiet && visible() && !cancellationPending()
            && !(waitingForRuntime && (phase === 'preparing' || phase === 'executing'))) signal(phase, id);
    };
    function refreshWaiting(): void {
        const session = useSessionStore.getState();
        const next = ready && !current?.terminalSeen && !current?.blocked && !cancellationPending()
            && (usePermissionStore.getState().pendingPermissions.length > 0
                || session.status === 'waiting_permission'
                || current?.status === 'waitingInteraction' || current?.status === 'waitingDependencies');
        if (next === waiting) return;
        waiting = next;
        clearPulse();
        if (waiting) signal('waiting');
        else if (ready && session.status !== 'idle' && !current?.terminalSeen && !current?.blocked
            && !cancellationPending() && (!current || ['running', 'queued'].includes(current.status))) signal('preparing');
    }
    function observeTools(quiet = false): void {
        if (!ready || !sessionId || !current || current.blocked || current.terminalSeen) return;
        const calls = useMessageStore.getState().activeToolCalls;
        if (calls === observedCalls) return;
        const previous = observedCalls;
        observedCalls = calls;
        for (const [key, call] of calls) {
            if (previous?.get(key) === call) continue;
            // Historical message blocks have no immutable Run ownership. They cannot
            // authorize a live animation, nor can a child partition impersonate the root.
            if (!belongsToRun(call.runtimePartitionKey, current.id)) continue;
            if (!call.toolUseId) continue;
            const phase = resultPhase(call.result)
                ?? (call.result ? null : call.status === 'error' ? 'failed' : 'preparing');
            if (phase) tool(call.toolUseId, phase, quiet || current.hydrating);
        }
    }
    function pulse(messageId?: string): void {
        if (!canObserve() || waiting || current?.blocked || current?.terminalSeen || cancellationPending()
            || (current && !['running', 'queued'].includes(current.status))
            || useSessionStore.getState().status === 'idle' || pulseTimer !== null) return;
        const stamp = generation;
        const run = current;
        pulseTimer = setTimeout(() => {
            pulseTimer = null;
            if (stamp !== generation || run !== current || !canObserve() || waiting || current?.blocked || current?.terminalSeen
                || cancellationPending() || (current && !['running', 'queued'].includes(current.status))
                || useSessionStore.getState().status === 'idle') return;
            if (messageId && (!run || runStream(useMessageStore.getState(), run.id)?.messageId !== messageId)) return;
            lastPulse = Date.now();
            signal('streaming');
        }, Math.max(0, 240 - (Date.now() - lastPulse)));
    }
    function shouldPoll(): boolean {
        if (discoveryBlocked) return false;
        if (current?.terminalSeen && tailPolls === 0 && Date.now() >= awaitingRunUntil) return false;
        return !initialized || tailPolls > 0 || Date.now() < awaitingRunUntil
            || useSessionStore.getState().status !== 'idle'
            || !!current && !current.blocked && !current.terminalSeen;
    }
    function schedule(delay = POLL_MS): void {
        if (!canObserve() || !shouldPoll()) return;
        if (busy) { if (delay === 0) pollAgain = true; return; }
        if (timer !== null && delay > 0) return;
        clearTimer();
        timer = setTimeout(() => { timer = null; void poll(); }, delay);
    }
    async function get(path: string, sid: string, controller: AbortController): Promise<unknown> {
        const response = await fetch(path, { headers: { 'X-Session-Id': sid }, signal: controller.signal });
        if (!response.ok) {
            const body = record(await response.json().catch(() => null));
            throw new ObservationError(response.status, typeof body?.code === 'string' ? body.code : undefined);
        }
        return response.json();
    }
    function parseRoot(value: unknown, sid: string): RunView | null {
        const root = record(value);
        if (!root || root.sessionId !== sid || typeof root.id !== 'string' || !root.id
            || typeof root.taskId !== 'string' || !root.taskId || typeof root.status !== 'string'
            || typeof root.cleanupStatus !== 'string' || !Number.isSafeInteger(root.version)
            || (root.parentRunId !== null && root.parentRunId !== undefined)) return null;
        return root as unknown as RunView;
    }
    function settle(run: CurrentRun): void {
        if (run.blocked || run.terminalSeen) return;
        const task = useTaskStore.getState().tasks.get(run.taskId);
        const phase = runStatusPhase(run.status, {
            cleanupStatus: run.cleanupStatus,
            taskStatus: ['partial', 'needsAttention', 'failed'].includes(task?.runtimeStatus ?? task?.status ?? '')
                ? task?.runtimeStatus ?? task?.status : run.taskStatus ?? task?.runtimeStatus ?? task?.status,
            cancellationPending: cancellationPending(),
        });
        if (isTerminalRun(run.status) && phase) {
            run.terminalSeen = true;
            tailPolls = 0;
            awaitingRunUntil = 0;
            clearPulse();
            if (!run.hydrating) signal(phase);
        } else if ((run.status === 'cancelling' || cancellationPending()
            || isTerminalRun(run.status)) && !run.neutral) {
            run.neutral = true;
            clearPulse();
            if (!run.hydrating) signal('reset');
        }
    }
    async function poll(): Promise<void> {
        if (!canObserve() || !shouldPoll() || busy || !sessionId) return;
        busy = true;
        pollAgain = false;
        const stamp = generation;
        const sid = sessionId;
        const controller = new AbortController();
        request = controller;
        const valid = () => !disposed && generation === stamp && sessionId === sid && ready && !controller.signal.aborted;
        let fetchingEvents = false;
        try {
            const raw = await get(`/api/runs/session/${encodeURIComponent(sid)}?limit=100`, sid, controller);
            if (!valid()) return;
            if (!Array.isArray(raw)) throw new Error('Invalid run list');
            const roots = raw.map(value => parseRoot(value, sid)).filter((root): root is RunView => root !== null);
            const latest = roots[0];
            const initial = !initialized;
            if (latest && latest.id !== current?.id && (initial || !knownRoots.has(latest.id))) {
                clearPulse();
                current = { ...latest, cursor: 0, terminalSeen: false, blocked: false, hydrating: initial, neutral: false };
                observedCalls = null;
                toolState.clear();
                if (!initial) awaitingRunUntil = 0;
            } else if (latest && current && current.id === latest.id && latest.version >= current.version
                && (!isTerminalRun(current.status) || isTerminalRun(latest.status))) {
                // Snapshot status is authoritative; an old event page never overwrites it.
                Object.assign(current, latest);
            }
            roots.forEach(root => knownRoots.add(root.id));
            if (knownRoots.size > 512) {
                for (const id of knownRoots) {
                    if (id !== current?.id) knownRoots.delete(id);
                    if (knownRoots.size <= 256) break;
                }
            }
            initialized = true;
            if (tailPolls > 0) tailPolls--;
            const run = current;
            refreshWaiting();
            if (run && !run.blocked && !run.terminalSeen) {
                observeTools(run.hydrating);
                fetchingEvents = true;
                let drained = false;
                for (let batch = 0; batch < MAX_PAGES_PER_POLL && valid(); batch++) {
                    const page = record(await get(`/api/runs/${encodeURIComponent(run.id)}/events?afterSeq=${run.cursor}&limit=500`, sid, controller));
                    if (!valid()) return;
                    if (!page || !Array.isArray(page.events)) throw new Error('Invalid run event page');
                    const events = page.events.map(record).filter((event): event is Record<string, unknown> => !!event
                        && event.runId === run.id && typeof event.seq === 'number' && Number.isSafeInteger(event.seq)
                        && event.seq > run.cursor && typeof event.eventType === 'string' && typeof event.eventData === 'string')
                        .sort((a, b) => Number(a.seq) - Number(b.seq));
                    for (const entry of events) {
                        const event = entry as unknown as VisualRunEvent;
                        if (event.seq <= run.cursor) continue;
                        const parsed = parseRunToolEvent(event);
                        if (parsed) tool(parsed.toolUseId, parsed.phase, run.hydrating, 'run');
                        const taskStatus = parseRunTaskStatus(event, run.taskId);
                        if (taskStatus) run.taskStatus = taskStatus;
                        run.cursor = event.seq;
                    }
                    if (page.hasMore !== true) { drained = true; break; }
                    if (events.length === 0) throw new Error('Run event page made no progress');
                    // nextSeq is not an authority to skip unobserved rows.
                }
                if (!valid()) return;
                refreshWaiting();
                if (drained) {
                    settle(run);
                    run.hydrating = false;
                }
            }
            failures = 0;
        } catch (error) {
            if (!valid()) return;
            if (error instanceof ObservationError && ([401, 403, 404].includes(error.status)
                || error.status === 409 && error.code === 'RUNTIME_CURSOR_EXPIRED')) {
                if (fetchingEvents && current) {
                    current.blocked = true;
                    clearPulse();
                    signal('reset');
                } else discoveryBlocked = true;
            } else failures = Math.min(failures + 1, 4);
        } finally {
            busy = false;
            if (request === controller) request = null;
            const immediate = generation !== stamp || pollAgain && failures === 0;
            pollAgain = false;
            if (!disposed) schedule(immediate ? 0 : Math.min(5000, POLL_MS * 2 ** failures));
        }
    }
    function resetProjection(nextSession: string | null, nextReady: boolean): void {
        generation++;
        request?.abort();
        clearTimer();
        clearPulse();
        sessionId = nextSession;
        ready = nextReady;
        waiting = false;
        current = null;
        initialized = false;
        discoveryBlocked = false;
        awaitingRunUntil = 0;
        tailPolls = 0;
        failures = 0;
        knownRoots.clear();
        toolState.clear();
        observedCalls = null;
        previousStatus = useSessionStore.getState().status;
        lastStreamingText = streamingStore.getSnapshot();
        signal('reset', undefined, 'binding');
    }
    function refreshContext(): void {
        if (disposed) return;
        const session = useSessionStore.getState();
        const connected = useBridgeStore.getState().bridgeStatus === 'connected';
        const nextReady = !!session.sessionId && connected && isSessionBindingReady(session.sessionId);
        const changed = session.sessionId !== sessionId || nextReady !== ready;
        if (changed) resetProjection(session.sessionId, nextReady);
        if (!connected && !disconnected) { disconnected = true; signal('disconnected'); }
        else if (connected) disconnected = false;
        refreshWaiting();
        if (ready && session.status !== previousStatus) {
            if (session.status === 'idle') { signal('reset'); tailPolls = 2; }
            else if (previousStatus === 'idle') {
                awaitingRunUntil = Date.now() + 10000;
                if (!waiting) signal('preparing');
            }
        }
        previousStatus = session.status;
        if (canObserve()) schedule(changed ? 0 : POLL_MS);
    }
    const unsubscribers = [
        useSessionStore.subscribe(refreshContext),
        useBridgeStore.subscribe(refreshContext),
        usePermissionStore.subscribe(refreshContext),
        subscribeSessionBinding(refreshContext),
        useTaskStore.subscribe((state, previous) => {
            if (!ready || !current) return;
            const task = state.tasks.get(current.taskId);
            const before = previous.tasks.get(current.taskId);
            if (task?.status !== before?.status || task?.runtimeStatus !== before?.runtimeStatus) schedule();
        }),
        useNotificationStore.subscribe((state, previous) => {
            if (!current || !sessionId || state.cancellationNotices[`${sessionId}:${current.id}`]
                === previous.cancellationNotices[`${sessionId}:${current.id}`]) return;
            if (cancellationPending()) { clearPulse(); signal('reset'); }
            refreshWaiting();
            if (ready) schedule(0);
        }),
        useMessageStore.subscribe((state, previous) => {
            if (!ready) return;
            if (state.activeToolCalls !== previous.activeToolCalls) { observeTools(); schedule(); }
            if (!current || current.hydrating || state.streamingPartitions === previous.streamingPartitions) return;
            const stream = runStream(state, current.id);
            const before = runStream(previous, current.id);
            if (stream?.messageId !== before?.messageId) clearPulse();
            if (stream && ((stream.content && stream.content !== before?.content)
                || (stream.thinkingContent && stream.thinkingContent !== before?.thinkingContent))) pulse(stream.messageId);
        }),
        streamingStore.subscribe(() => {
            const text = streamingStore.getSnapshot();
            if (text !== lastStreamingText) { lastStreamingText = text; if (text) pulse(); }
        }),
        useRunStore.subscribe((state, previous) => {
            // A current-root recovery update invalidates old in-flight observations.
            // The recovery ID is global, so restart a silent REST-local baseline at 0.
            if (!ready || !current) return;
            const snapshot = state.recoverySnapshots.get(current.id);
            if (snapshot === previous.recoverySnapshots.get(current.id)
                && state.recoveryEventSeq.get(current.id) === previous.recoveryEventSeq.get(current.id)) return;
            if (!snapshot || snapshot.id !== current.id
                || snapshot.sessionId !== undefined && snapshot.sessionId !== sessionId
                || snapshot.parentRunId != null) return;
            resetProjection(sessionId, ready);
            schedule(0);
        }),
    ];
    const visibility = () => {
        if (!visible()) { clearTimer(); clearPulse(); request?.abort(); }
        else schedule(0);
    };
    document.addEventListener('visibilitychange', visibility);
    refreshContext();
    return { dispose() {
        if (disposed) return;
        disposed = true;
        generation++;
        clearTimer();
        clearPulse();
        request?.abort();
        unsubscribers.forEach(unsubscribe => unsubscribe());
        document.removeEventListener('visibilitychange', visibility);
        toolState.clear();
        observedCalls = null;
    } };
}
