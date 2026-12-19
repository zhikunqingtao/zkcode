import type { VisualPhase } from './types';

export type ToolPhase = Extract<VisualPhase, 'preparing' | 'executing' | 'succeeded' | 'failed' | 'cancelled'>;
type Source = 'store' | 'run';
export const isTerminalTool = (phase: ToolPhase): boolean => ['succeeded', 'failed', 'cancelled'].includes(phase);

/** Keys are scoped by Session/Run by the observer; a late start never revives a result. */
export class VisualToolState {
    private tools = new Map<string, { phase: ToolPhase; source: Source }>();
    accept(id: string, phase: ToolPhase, source: Source = 'store'): boolean {
        const previous = this.tools.get(id);
        if (previous) {
            if (isTerminalTool(previous.phase)) {
                // Only refine a generic store failure into an authoritative cancellation.
                if (!(previous.phase === 'failed' && previous.source === 'store'
                    && phase === 'cancelled' && source === 'run')) return false;
            } else if (previous.phase === 'executing' && phase === 'preparing') return false;
            if (previous.phase === phase) {
                if (source === 'run') previous.source = source;
                return false;
            }
        }
        this.tools.set(id, { phase, source });
        return true;
    }
    clear(): void { this.tools.clear(); }
}

export function record(value: unknown): Record<string, unknown> | null {
    return value !== null && typeof value === 'object' && !Array.isArray(value)
        ? value as Record<string, unknown> : null;
}

export function resultPhase(result: unknown): ToolPhase | null {
    const value = record(result);
    if (!value) return null;
    const metadata = record(value.metadata);
    const cleanup = value.cleanupStatus ?? metadata?.cleanupStatus;
    if (cleanup === 'pending') return null;
    if (cleanup === 'unconfirmed') return 'failed';
    const status = value.executionStatus ?? metadata?.executionStatus;
    if (status === 'cancelled') return 'cancelled';
    if (status === 'failed' || status === 'timed_out') return 'failed';
    if (status === 'succeeded') return value.isError === true ? 'failed' : 'succeeded';
    // Explicit nonterminal/unknown status cannot become success through isError=false.
    if (status !== undefined) return value.isError === true ? 'failed' : null;
    return typeof value.isError === 'boolean' ? value.isError ? 'failed' : 'succeeded' : null;
}

export interface VisualRunEvent {
    runId: string;
    seq: number;
    eventType: string;
    eventData: string;
}

/** Read only identity and lifecycle metadata; no tool content is passed to a renderer. */
export function parseRunToolEvent(event: VisualRunEvent): { toolUseId: string; phase: ToolPhase } | null {
    if (!['tool_started', 'tool_finished', 'ws_tool_result'].includes(event.eventType)) return null;
    try {
        const envelope = record(JSON.parse(event.eventData));
        const data = record(envelope?.data);
        if (!envelope || envelope.entityId !== event.runId || !data || data.truncated === true) return null;
        const schema = event.eventType === 'ws_tool_result' ? 4 : 2;
        if (envelope.schemaVersion !== schema) return null;
        const id = envelope.toolUseId;
        if (typeof id !== 'string' || !id || (data.toolUseId !== undefined && data.toolUseId !== id)) return null;
        if (event.eventType === 'tool_started') return { toolUseId: id, phase: 'executing' };
        if (event.eventType === 'ws_tool_result') {
            const phase = resultPhase(data.result);
            return phase ? { toolUseId: id, phase } : null;
        }
        // /api/verify writes the diagnostic schema-2 completion with ok + cleanupStatus.
        if (typeof data.ok !== 'boolean') return null;
        if (data.cleanupStatus === 'pending') return null;
        if (!data.ok || data.cleanupStatus === 'unconfirmed') return { toolUseId: id, phase: 'failed' };
        return cleanupConfirmed(data.cleanupStatus) ? { toolUseId: id, phase: 'succeeded' } : null;
    } catch { return null; }
}

export function cleanupConfirmed(status: unknown): boolean {
    return status === 'confirmed' || status === 'notRequired';
}

export interface RunCompletionFacts {
    cleanupStatus?: unknown;
    taskStatus?: unknown;
    cancellationPending?: boolean;
}

export function runStatusPhase(status: string, facts: RunCompletionFacts = {}): VisualPhase | null {
    // A pending cancellation cannot hide a confirmed failure or cleanup problem.
    if (status === 'failed' || status === 'interrupted' || facts.taskStatus === 'partial'
        || facts.taskStatus === 'needsAttention' || facts.taskStatus === 'failed'
        || facts.cleanupStatus === 'unconfirmed') return 'failed';
    if (facts.cancellationPending) return null;
    if (status === 'waitingInteraction' || status === 'waitingDependencies') return 'waiting';
    if (facts.cleanupStatus === 'pending' || facts.taskStatus === 'cancelled' && status !== 'cancelled') return null;
    if (status === 'completed') return cleanupConfirmed(facts.cleanupStatus) ? 'complete' : null;
    if (status === 'cancelled') return cleanupConfirmed(facts.cleanupStatus) ? 'cancelled' : null;
    return null;
}

export function isTerminalRun(status: string): boolean {
    return ['completed', 'failed', 'cancelled', 'interrupted'].includes(status);
}

/** Task result status lives beside the Run status in Rust, and may be partial. */
export function parseRunTaskStatus(event: VisualRunEvent, taskId: string): string | null {
    if (event.eventType !== 'task_result_available' && event.eventType !== 'task_needs_attention') return null;
    try {
        const envelope = record(JSON.parse(event.eventData));
        const data = event.eventType === 'task_result_available' ? envelope
            : envelope?.schemaVersion === 2 && envelope.entityId === event.runId ? record(envelope.data) : null;
        if (!data || data.protocolVersion !== 4 || data.runId !== event.runId || data.taskId !== taskId) return null;
        if (event.eventType === 'task_needs_attention') return 'needsAttention';
        if (data.partial === true || data.resultStatus === 'partial') return 'partial';
        if (data.resultStatus === 'error') return 'failed';
        if (data.resultStatus === 'cancelled') return 'cancelled';
        return data.resultStatus === 'complete' ? 'succeeded' : null;
    } catch { return null; }
}
