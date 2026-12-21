import { beforeEach, describe, expect, it } from 'vitest';
import { useMessageStore } from '@/store/messageStore';
import type { Message, Usage } from '@/types';
const usage: Usage = { inputTokens: 0, outputTokens: 0, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 };
function tool(message: Message, id: string) { return message.type === 'assistant' ? message.content.find(b => b.type === 'tool_use' && b.toolUseId === id) : undefined; }
beforeEach(() => useMessageStore.getState().clearMessages());
describe('native tool lifetime across assistant segments', () => {
    it('retains input and result in the sealed message and keeps the terminal replay guard', () => {
        const store = useMessageStore.getState();
        store.appendStreamDelta('work'); store.startToolCall('read', 'Read', {});
        store.updateToolCallInput('read', { path: 'a.ts' }); store.completeToolCall('read', { content: 'ok', isError: false });
        store.finalizeStream(usage); store.startToolCall('read', 'Read', {});
        const state = useMessageStore.getState();
        expect(tool(state.messages[0], 'read')).toMatchObject({ input: { path: 'a.ts' }, result: { content: 'ok', isError: false } });
        expect(state.activeToolCalls.get('read')?.status).toBe('completed');
        expect(state.streamingMessageId).toBeNull();
    });
    it('a late result patches a previously sealed tool without opening another message', () => {
        const store = useMessageStore.getState(); store.startToolCall('read', 'Read', { path: 'a' }); store.finalizeAssistantSegment();
        store.completeToolCall('read', { content: 'late', isError: false });
        const state = useMessageStore.getState(); expect(state.messages).toHaveLength(1);
        expect(tool(state.messages[0], 'read')).toMatchObject({ result: { content: 'late' } });
    });
    it('an error seals unfinished root tools without changing child partitions or completed results', () => {
        const store = useMessageStore.getState(); store.startToolCall('root', 'Read', {}); store.startToolCall('child', 'Read', {}, 'child');
        store.startToolCall('done', 'Read', {}); store.completeToolCall('done', { content: 'real result', isError: false });
        store.finalizeAssistantSegment(); store.failAllRunningToolCalls('run failed');
        const state = useMessageStore.getState();
        expect(state.activeToolCalls.get('root')?.status).toBe('error');
        expect(state.activeToolCalls.get('child\0child')?.status).toBe('preparing');
        expect(state.activeToolCalls.get('done')?.result?.content).toBe('real result');
        expect(tool(state.messages[0], 'root')).toMatchObject({ result: { content: 'run failed', isError: true } });
    });
    it('authoritative committed results guard against delayed duplicate starts after reconciliation', () => {
        const result: Message = { type: 'assistant', uuid: 'committed', timestamp: 1, usage, stopReason: 'end_turn', content: [{ type: 'tool_use', toolUseId: 'read', toolName: 'Read', input: {}, result: { content: 'real', isError: false } }] };
        const store = useMessageStore.getState(); expect(store.reconcileCommittedRun(null, [result])).toBe(true);
        store.startToolCall('read', 'Read', {}); expect(useMessageStore.getState().messages).toEqual([result]);
        expect(useMessageStore.getState().activeToolCalls.has('read')).toBe(false);
    });
    it('unknown input and result frames remain recoverable instead of being discarded', () => {
        const store = useMessageStore.getState(); store.updateToolCallInput('recovered', { a: 1 });
        store.completeToolCall('recovered', { content: 'ok', isError: false });
        expect(useMessageStore.getState().activeToolCalls.get('recovered')).toMatchObject({ input: { a: 1 }, status: 'completed', result: { content: 'ok' } });
    });
});

describe('history projection when providers reuse tool IDs', () => {
    const boundary = (id: string): Message => ({
        type: 'system', uuid: 'boundary-' + id, timestamp: 1, subtype: 'task_boundary',
        metadata: { boundary_kind: 'run', task_id: id }, content: '',
    });
    const segment = (uuid: string, ...ids: string[]): Message => ({
        type: 'assistant', uuid, timestamp: 1, usage, stopReason: 'tool_use',
        content: ids.map(toolUseId => ({ type: 'tool_use', toolUseId, toolName: 'Read', input: { path: uuid } })),
    });
    const result = (uuid: string, id: string, isError = false): Message => ({
        type: 'user', uuid, timestamp: 1,
        content: [{ type: 'tool_result', toolUseId: id, content: uuid, isError, metadata: { receipt: uuid } }],
    });
    it.each(['restore', 'commit'])('keeps each receipt with its preceding invocation on %s', source => {
        const store = useMessageStore.getState();
        const messages: Message[] = [
            boundary('one'), segment('first', 'shared', 'second'), result('second-result', 'second'),
            { type: 'user', uuid: 'steering', timestamp: 1, meta: { steering: true }, content: [{ type: 'text', text: 'continue' }] },
            result('first-result', 'shared'), result('duplicate', 'shared', true),
            boundary('two'), segment('next', 'shared'), result('new-error', 'shared', true),
        ];
        if (source === 'restore') store.restoreSessionSnapshot(messages, []);
        else expect(store.reconcileCommittedRun(null, messages)).toBe(true);
        const rows = useMessageStore.getState().messages;
        expect(rows.map(row => row.uuid)).toEqual(['boundary-one', 'first', 'steering', 'boundary-two', 'next']);
        expect(tool(rows[1], 'shared')).toMatchObject({ result: { content: 'first-result', isError: false, metadata: { receipt: 'first-result' } } });
        expect(tool(rows[1], 'second')).toMatchObject({ result: { content: 'second-result' } });
        expect(tool(rows[4], 'shared')).toMatchObject({ result: { content: 'new-error', isError: true } });
        expect(tool(messages[1], 'shared')).not.toHaveProperty('result');
    });

    it('keeps mixed text and images, and does not attach an orphan or duplicate to a later call', () => {
        const store = useMessageStore.getState();
        const text = { type: 'text' as const, text: 'additional note' };
        const image = { type: 'image' as const, mediaType: 'image/png', base64Data: 'AA==' };
        store.restoreSessionSnapshot([
            result('orphan', 'shared'), segment('first', 'shared', 'parallel'),
            { type: 'user', uuid: 'mixed', timestamp: 1, content: [
                { type: 'tool_result', toolUseId: 'shared', content: 'original', isError: false }, text, image,
            ] },
            result('late', 'parallel'), result('duplicate', 'shared'), segment('later', 'shared'),
        ], []);
        const rows = useMessageStore.getState().messages;
        expect(rows.map(row => row.uuid)).toEqual(['first', 'mixed', 'later']);
        expect(tool(rows[0], 'shared')).toMatchObject({ result: { content: 'original' } });
        expect(tool(rows[0], 'parallel')).toMatchObject({ result: { content: 'late' } });
        expect(rows[1]).toMatchObject({ content: [text, image] });
        expect(tool(rows[2], 'shared')).not.toHaveProperty('result');
    });

    it('restores a pending owner even if another Run completed the same tool ID', () => {
        const store = useMessageStore.getState();
        const call = { toolName: 'Read', toolUseId: 'shared', runtimePartitionKey: 'sourceRun:live', input: { path: 'active' } };
        store.restoreSessionSnapshot([
            boundary('old'), segment('old-call', 'shared'), result('old-result', 'shared'),
            boundary('live'), segment('active', 'shared'),
        ], [call]);
        const restored = useMessageStore.getState();
        expect(restored.messages.map(m => m.uuid)).toEqual(['boundary-old', 'old-call', 'boundary-live', 'active']);
        expect(tool(restored.messages[3], 'shared')).not.toHaveProperty('result');
        store.completeToolCall('shared', { content: 'success', isError: false }, call.runtimePartitionKey);
        const rows = useMessageStore.getState().messages;
        expect(tool(rows[1], 'shared')).toMatchObject({ result: { content: 'old-result' } });
        expect(tool(rows[3], 'shared')).toMatchObject({ result: { content: 'success' } });
    });

    it('does not borrow an interrupted owner from a prior Run when the live segment is missing', () => {
        const store = useMessageStore.getState();
        const call = { toolName: 'Read', toolUseId: 'shared', runtimePartitionKey: 'sourceRun:live', input: { path: 'active' } };
        store.restoreSessionSnapshot([boundary('old'), segment('old-call', 'shared'), boundary('live')], [call]);
        store.completeToolCall('shared', { content: 'live', isError: false }, call.runtimePartitionKey);
        const rows = useMessageStore.getState().messages;
        expect(rows).toHaveLength(4);
        expect(tool(rows[1], 'shared')).not.toHaveProperty('result');
        expect(tool(rows[3], 'shared')).toMatchObject({ input: { path: 'active' }, result: { content: 'live' } });
    });
});
