import { UNRESOLVED_TOOL, type ContentBlock, type Message } from '@/types';
import { isInstructionalUserMessage, visibleHistory } from './turnProjection';

interface ToolOccurrence {
    id: string;
    uuid: string;
    runId?: string;
    block: Extract<ContentBlock, { type: 'tool_use' }>;
    startTime: number;
    endTime?: number;
}

export function belongsToRun(partition: string | undefined, runId: string): boolean {
    return partition === `sourceRun:${runId}` || partition === `run:${runId}`;
}

/**
 * Provider IDs are unique only within a Run. Consume each receipt once, in
 * transcript order, allowing a parallel batch to finish in any order. Only
 * cloned tool blocks are updated; the wire messages stay immutable.
 */
export function projectToolHistory(messages: Message[], activePartition?: string) {
    const pending = new Map<string, ToolOccurrence>();
    const calls = new Map<string, ToolOccurrence>();
    const projected: Message[] = [];
    let runId: string | undefined;
    for (const message of visibleHistory(messages)) {
        if (message.type === 'system' && message.subtype === 'task_boundary') {
            // Live TodoWrite boundaries carry the same Run as the current batch.
            // Persisted root boundaries store the Run ID under task_id.
            const root = message.metadata?.boundary_kind === 'run';
            const next = message.metadata?.runId ?? (root ? message.metadata?.task_id : undefined);
            if (root || (typeof next === 'string' && next !== runId)) {
                pending.clear();
                runId = typeof next === 'string' ? next : undefined;
            }
        }
        if (message.type === 'assistant') {
            const content = message.content.map(block => {
                if (block.type !== 'tool_use') return block;
                // A message owns each invocation. A repeated provider ID in another
                // batch must not overwrite this call, even in history without Run IDs.
                const id = JSON.stringify([message.uuid, block.toolUseId]);
                const owner: ToolOccurrence = {
                    id, uuid: message.uuid, runId, block: block.result ? block : { ...block },
                    startTime: message.timestamp,
                };
                calls.set(id, owner);
                if (block.result) {
                    pending.delete(block.toolUseId);
                } else {
                    if (runId && !belongsToRun(activePartition, runId)) {
                        owner.block[UNRESOLVED_TOOL] = { partitionKey: `sourceRun:${runId}`, status: 'interrupted' };
                    }
                    pending.set(block.toolUseId, owner);
                }
                return owner.block;
            });
            projected.push({ ...message, content });
        } else if (message.type === 'user') {
            const content = message.content.filter(block => {
                if (block.type !== 'tool_result') return true;
                const owner = pending.get(block.toolUseId);
                if (owner) {
                    owner.endTime = message.timestamp;
                    owner.block.result = { content: block.content, isError: block.isError, metadata: block.metadata };
                    delete owner.block[UNRESOLVED_TOOL];
                    pending.delete(block.toolUseId);
                }
                return false;
            });
            // A fresh instruction starts a new turn. Steering and todo changes
            // inside a batch must not lose ownership of unfinished calls.
            if (content.length === message.content.length && isInstructionalUserMessage(message)) pending.clear();
            if (content.length) projected.push({ ...message, content });
        } else {
            projected.push(message);
        }
    }
    return { projected, pending, runId, calls: [...calls.values()] };
}
