import { describe, expect, it } from 'vitest';
import type { Message } from '@/types';
import { useMessageStore } from '../messageStore';
import { projectTurnFileChanges } from './turnFileChanges';
const message = (id: string, toolName = 'Edit', path = '/src/a.ts', isError = false): Message => ({
    type: 'assistant', uuid: id, timestamp: 1, stopReason: '', usage: { inputTokens: 0, outputTokens: 0, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 },
    content: [{ type: 'tool_use', toolUseId: id, toolName, input: { file_path: path, old_string: 'old', new_string: 'new', content: 'written' }, result: { isError, content: 'done', metadata: { filePath: path, diff: '-actual\n+replacement' } } }],
});
describe('turn file changes', () => {
    it('uses actual diff, deduplicates ids and keeps per-file execution order', () => {
        const files = projectTurnFileChanges([message('a'), message('b', 'Write'), message('a')]);
        expect(files).toHaveLength(1);
        expect(files[0].operations.map(o => o.kind)).toEqual(['编辑', '写入']);
        expect(files[0].operations[0].id).not.toBe(files[0].operations[1].id);
        expect(files[0].operations[0].content).toBe('-actual\n+replacement');
        expect(files[0].operations[1]).toMatchObject({ kind: '写入', label: '写入内容', content: 'written' });
    });
    it('excludes errors, read/search/shell, unsupported delete and partial batch tools', () => {
        expect(projectTurnFileChanges([message('e', 'Edit', '/a', true), ...['Read','Grep','Bash','Delete','MultiEdit','mcp_write'].map(n => message(n,n))])).toEqual([]);
    });
    it('ignores pending inputs and keeps real-time results with their own Run even if IDs collide', () => {
        const store = useMessageStore.getState();
        store.clearMessages();
        const files = () => projectTurnFileChanges(useMessageStore.getState().messages);
        store.startToolCall('same', 'Write', { content: 'first' }, 'sourceRun:r1');
        expect(files()).toEqual([]);
        store.completeToolCall('same', { content: 'create: /one', isError: false }, 'sourceRun:r1');
        store.startToolCall('same', 'Write', { content: 'second' }, 'sourceRun:r2');
        expect(files().map(file => file.path)).toEqual(['/one']);
        store.completeToolCall('same', { content: 'create: /two', isError: false }, 'sourceRun:r2');
        expect(files().map(file => [file.path, file.operations[0].content])).toEqual([
            ['/one', 'first'], ['/two', 'second'],
        ]);
        store.clearMessages();
    });
    it('supports separate historical result blocks and missing content without reading disk', () => {
        const m = message('a'); if (m.type !== 'assistant' || m.content[0].type !== 'tool_use') throw Error();
        delete m.content[0].result; m.content[0].input = {};
        const result: Message = { type: 'user', uuid: 'r', timestamp: 2, content: [{ type: 'tool_result', toolUseId: 'a', isError: false, content: 'ok', metadata: { filePath: '/a' } }] };
        expect(projectTurnFileChanges([m,result])[0].operations[0].content).toBeUndefined();
        expect(projectTurnFileChanges([result])).toEqual([]);
    });
    it('recognizes metadata-free native historical receipts, but not generic success text', () => {
        const m = message('history');
        if (m.type !== 'assistant' || m.content[0].type !== 'tool_use') throw Error();
        m.content[0].result = { content: 'Edited: /src/a.ts', isError: false, metadata: {} };
        expect(projectTurnFileChanges([m])[0]).toMatchObject({ path: '/src/a.ts', operations: [{ label: '修改片段', content: '- old\n+ new' }] });
        m.content[0].result.isError = true;
        expect(projectTurnFileChanges([m])).toEqual([]);
        m.content[0].result = { content: 'Will edit: /src/a.ts', isError: false };
        expect(projectTurnFileChanges([m])).toEqual([]);
        m.content[0].toolName = 'Write';
        m.content[0].result.content = 'update: /src/a.ts';
        expect(projectTurnFileChanges([m])[0].operations[0].kind).toBe('写入');
    });

    it('does not merge relative and absolute paths, or treat absent metadata as proof', () => {
        expect(projectTurnFileChanges([message('a','Edit','src/a'), message('b','Edit','/src/a')])).toHaveLength(2);
        const m = message('a'); if (m.type !== 'assistant' || m.content[0].type !== 'tool_use') throw Error();
        m.content[0].result = { content: 'ok', isError: false };
        expect(projectTurnFileChanges([m])).toEqual([]);
    });
    it('pairs each file with its own receipt even if later calls reuse a provider ID', () => {
        const first = message('same', 'Edit', '/first');
        const next = { ...message('same', 'Write', '/next'), uuid: 'next' };
        const repeated = { ...message('same', 'Edit', '/first'), uuid: 'third' };
        const failed = { ...message('same', 'Write', '/failed', true), uuid: 'last' };
        const files = projectTurnFileChanges([first, next, repeated, failed]);
        expect(files.map(file => file.path)).toEqual(['/first', '/next']);
        expect(files[0].operations).toHaveLength(2);
        expect(files[0].operations[0].id).not.toBe(files[0].operations[1].id);
        expect(files[1].operations[0]).toMatchObject({ kind: '写入', content: 'written' });
    });
});
