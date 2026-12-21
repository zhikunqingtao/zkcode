import { create } from 'zustand';

export type MemorySource = 'AUTO' | 'USER' | 'TOOL';
export interface MemoryEntry {
    id?: string;
    source: MemorySource;
    category: string;
    title?: string;
    timestamp: string;
    content: string;
    [key: string]: unknown;
}
export interface MemoryDocument {
    content: string;
    entries: MemoryEntry[];
    revision: number;
    updatedAt: string | null;
    maxSize: number;
    globalPreferencesEnabled?: boolean;
}
interface DraftBase {
    revision: number;
    onSaved: (snapshot: MemoryDocument) => void;
}

interface MemoryStore extends MemoryDocument {
    scope: 'global' | 'project';
    projectPath: string;
    size: number;
    loading: boolean;
    saving: boolean;
    loaded: boolean;
    error: string | null;
    conflict: boolean;
    dirty: boolean;
    loadFile: () => Promise<MemoryDocument | null>;
    saveRaw: (content: string, base?: DraftBase) => Promise<boolean>;
    saveEntries: (entries: MemoryEntry[], base?: DraftBase) => Promise<boolean>;
    setDirty: (dirty: boolean) => void;
    setScope: (scope: 'global' | 'project', projectPath?: string) => Promise<void>;
}
const byteSize = (content: string) => new TextEncoder().encode(content).length;
function parseDocument(value: unknown): MemoryDocument {
    const document = value as Partial<MemoryDocument> | null;
    if (!document || typeof document.content !== 'string' || !Array.isArray(document.entries)
            || typeof document.revision !== 'number' || !Number.isSafeInteger(document.revision)
            || document.revision < 0 || document.entries.some(entry => !entry || typeof entry.content !== 'string')) {
        throw new Error('记忆响应格式无效');
    }
    return {
        content: document.content, entries: document.entries.map(entry => ({ ...entry,
            timestamp: entry.timestamp || entry.updatedAt || entry.createdAt || '',
        } as MemoryEntry)), revision: document.revision,
        globalPreferencesEnabled: document.globalPreferencesEnabled === true,
        updatedAt: document.updatedAt ?? null, maxSize: document.maxSize ?? 0,
    };
}

export const useMemoryStore = create<MemoryStore>((set, get) => {
    let readSequence = 0;
    let scopeVersion = 0;
    // Writes complete independently of the editor lifecycle. Only reads of the
    // same scope must wait. Switching projects never waits for an unrelated PUT.
    const writes = new Map<string, Promise<void>>();
    const key = () => get().scope === 'global' ? 'global' : `project:${get().projectPath}`;
    const context = () => ({
        scope: get().scope,
        projectPath: get().scope === 'project' ? get().projectPath : undefined,
    });
    const save = async (suffix: string, change: object, base?: DraftBase): Promise<boolean> => {
        const currentKey = key();
        if (writes.has(currentKey) || !get().loaded || get().conflict) return false;
        const version = scopeVersion;
        const body = { ...context(), expectedRevision: base?.revision ?? get().revision, ...change };
        let release!: () => void;
        writes.set(currentKey, new Promise<void>(resolve => { release = resolve; }));
        readSequence++;
        set({ saving: true, loading: false, error: null });
        const controller = new AbortController();
        // A timeout covers both the headers and the body. It says nothing about
        // whether the server has committed, so the draft keeps its old revision.
        const deadline = setTimeout(() => controller.abort(), 15_000);
        try {
            const response = await fetch(`/api/memory/document${suffix}`, {
                method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
                signal: controller.signal,
            });
            if (version !== scopeVersion) return false;
            if (response.status === 409) {
                set({ conflict: true });
                return false;
            }
            if (response.status === 413) throw new Error('文档超出记忆大小上限，请缩短内容后重试。');
            if (!response.ok) throw new Error(`保存记忆失败（HTTP ${response.status}）`);
            const document = parseDocument(await response.json());
            if (version !== scopeVersion) return false;
            if (document.revision <= body.expectedRevision) throw new Error('无法确认保存后的记忆版本，请刷新核对。');
            set({ ...document, size: byteSize(document.content), dirty: false, conflict: false });
            base?.onSaved(document);
            return true;
        } catch (error) {
            if (version === scopeVersion) set({ error: controller.signal.aborted
                ? '保存超时，结果未确认。草稿已保留，请先复制草稿并刷新核对。'
                : error instanceof Error ? error.message : '保存记忆失败' });
            return false;
        } finally {
            clearTimeout(deadline);
            writes.delete(currentKey);
            if (key() === currentKey) set({ saving: false });
            release();
        }
    };
    return {
        scope: 'global', projectPath: '', content: '', entries: [], revision: 0, updatedAt: null,
        maxSize: 0, size: 0, loading: false, saving: false, loaded: false, error: null,
        conflict: false, dirty: false,
        setDirty: dirty => set({ dirty }),
        setScope: async (scope, projectPath = '') => {
            scopeVersion++;
            set({ scope, projectPath, globalPreferencesEnabled: undefined, content: '', entries: [], revision: 0, loaded: false, dirty: false,
                updatedAt: null, size: 0, maxSize: 0, conflict: false, error: null,
                saving: writes.has(scope === 'global' ? 'global' : `project:${projectPath}`) });
            await get().loadFile();
        },
        loadFile: async () => {
            const request = ++readSequence;
            const pending = writes.get(key());
            set({ loading: true, error: null });
            if (pending) await pending;
            if (request !== readSequence) return null;
            const writeError = pending ? get().error : null;
            const controller = new AbortController();
            const deadline = setTimeout(() => controller.abort(), 15_000);
            try {
                const selected = context();
                if (selected.scope === 'project' && !selected.projectPath) throw new Error('请选择项目');
                const query = new URLSearchParams({ scope: selected.scope,
                    ...(selected.projectPath ? { projectPath: selected.projectPath } : {}) });
                const response = await fetch(`/api/memory/document?${query}`, {
                    cache: 'no-store', signal: controller.signal,
                });
                if (!response.ok) throw new Error(`读取记忆失败（HTTP ${response.status}）`);
                const document = parseDocument(await response.json());
                if (request !== readSequence) return null;
                set({ ...document, size: byteSize(document.content),
                    loading: false, loaded: true, conflict: false, dirty: false, error: writeError });
                return document;
            } catch (error) {
                // A failed refresh does not invalidate a previously loaded baseline.
                if (request === readSequence) set({ loading: false, error: writeError ??
                    (controller.signal.aborted ? '读取记忆超时' : error instanceof Error ? error.message : '读取记忆失败') });
                return null;
            } finally {
                clearTimeout(deadline);
            }
        },
        saveRaw: (content, base) => save('', { content }, base),
        saveEntries: (entries, base) => save('/entries', { entries: entries.map(entry => ({
            id: entry.id, category: entry.category, title: entry.title ?? entry.content.trim().split('\n')[0].slice(0, 120),
            content: entry.content, keywords: entry.keywords ?? null, source: entry.source,
        })) }, base),
    };
});
