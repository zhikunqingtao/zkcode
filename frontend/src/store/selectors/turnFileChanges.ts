import type { Message } from '@/types';
import { projectToolHistory } from './toolHistory';

export interface TurnFileOperation {
    id: string;
    kind: '编辑' | '写入';
    label: '差异记录' | '修改片段' | '写入内容';
    content?: string;
}
export interface TurnFileChange { path: string; operations: TurnFileOperation[]; }

/** Live completion and snapshot restore both bind the actual receipt to its
 * owning block. Looking it up again by provider ID can borrow another Run's edit. */
export function projectTurnFileChanges(messages: Message[]): TurnFileChange[] {
    const files = new Map<string, TurnFileChange>();
    for (const { id, block: use } of projectToolHistory(messages).calls) {
        if (use.toolName !== 'Edit' && use.toolName !== 'Write') continue;
        const result = use.result;
        if (!result || result.isError !== false) continue;
        const meta = result.metadata;
        if (meta?.executionStatus && meta.executionStatus !== 'succeeded') continue;
        if (meta?.effectState && meta.effectState !== 'applied' && meta.effectState !== 'APPLIED') continue;
        // Historical public messages may retain the native success receipt but omit metadata.
        // Match the complete native receipt, never arbitrary mentions of a file in output.
        const receipt = use.toolName === 'Edit'
            ? /^(?:Edited|Created): ([^\r\n]+)$/.exec(result.content)
            : /^(?:create|update): ([^\r\n]+)$/.exec(result.content);
        const path = meta?.filePath ?? receipt?.[1];
        if (typeof path !== 'string' || !path.trim()) continue;
        const input = use.input;
        const params = input && typeof input === 'object' && !Array.isArray(input)
            ? input as Record<string, unknown> : {};
        let operation: TurnFileOperation;
        if (use.toolName === 'Edit') {
            const diff = typeof meta?.diff === 'string' && meta.diff.length > 0 ? meta.diff : undefined;
            const oldText = params.old_string, newText = params.new_string;
            const snippet = typeof oldText === 'string' && typeof newText === 'string'
                ? [...(oldText ? oldText.split('\n').map(line => `- ${line}`) : []),
                    ...(newText ? newText.split('\n').map(line => `+ ${line}`) : [])].join('\n') : undefined;
            operation = { id, kind: '编辑', label: diff ? '差异记录' : '修改片段', content: diff ?? snippet };
        } else {
            operation = { id, kind: '写入', label: '写入内容', content: typeof params.content === 'string' ? params.content : undefined };
        }
        const file = files.get(path) ?? { path, operations: [] };
        file.operations.push(operation);
        files.set(path, file);
    }
    return [...files.values()];
}
