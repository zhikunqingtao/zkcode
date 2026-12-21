import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { useMemoryStore } from './memoryStore';
const doc = (content: string, revision = 1) => ({ content, entries: [], revision, updatedAt: null, maxSize: 100000 });
const response = (content: unknown, status = 200) => ({ ok: status < 400, status, json: async () => content });
beforeEach(() => useMemoryStore.setState({ scope: 'global', projectPath: '', content: '', entries: [], revision: 0, loaded: false, loading: false, saving: false, conflict: false, dirty: false, error: null }));
afterEach(() => vi.unstubAllGlobals());
describe('SQLite memory document contract', () => {
    it('saves with the revision and scope and adopts only the server response', async () => {
        const fetchMock = vi.fn().mockResolvedValueOnce(response(doc('initial', 3))).mockResolvedValueOnce(response(doc('normalized', 4)));
        vi.stubGlobal('fetch', fetchMock);
        await useMemoryStore.getState().setScope('project', '/tmp/project');
        expect(await useMemoryStore.getState().saveRaw('draft')).toBe(true);
        expect(JSON.parse(fetchMock.mock.calls[1][1].body)).toEqual({ scope: 'project', projectPath: '/tmp/project', expectedRevision: 3, content: 'draft' });
        expect(useMemoryStore.getState()).toMatchObject({ content: 'normalized', revision: 4, dirty: false });
    });
    it('keeps the saved content and dirty state when the revision conflicts', async () => {
        vi.stubGlobal('fetch', vi.fn().mockResolvedValueOnce(response(doc('initial'))).mockResolvedValueOnce(response({}, 409)));
        await useMemoryStore.getState().loadFile(); useMemoryStore.getState().setDirty(true);
        expect(await useMemoryStore.getState().saveRaw('draft')).toBe(false);
        expect(useMemoryStore.getState()).toMatchObject({ content: 'initial', dirty: true, conflict: true, revision: 1 });
        expect(await useMemoryStore.getState().saveRaw('second')).toBe(false);
    });
    it('cannot mistake an invalid or failed save response for success and permits retry', async () => {
        vi.stubGlobal('fetch', vi.fn().mockResolvedValueOnce(response(doc('initial'))).mockResolvedValueOnce(response({ ok: true })).mockResolvedValueOnce(response(doc('retry', 2))));
        await useMemoryStore.getState().loadFile();
        expect(await useMemoryStore.getState().saveRaw('draft')).toBe(false);
        expect(useMemoryStore.getState().content).toBe('initial');
        expect(await useMemoryStore.getState().saveRaw('retry')).toBe(true);
    });
    it('ignores a late save after switching from global memory to another project', async () => {
        let finish!: (value: unknown) => void;
        vi.stubGlobal('fetch', vi.fn().mockResolvedValueOnce(response(doc('global'))).mockImplementationOnce(() => new Promise(resolve => { finish = resolve; })).mockResolvedValueOnce(response(doc('project', 8))));
        await useMemoryStore.getState().loadFile(); const saving = useMemoryStore.getState().saveRaw('old save');
        await useMemoryStore.getState().setScope('project', '/tmp/project'); finish(response(doc('old save', 2)));
        expect(await saving).toBe(false);
        expect(useMemoryStore.getState()).toMatchObject({ scope: 'project', content: 'project', revision: 8 });
    });
    it('does not send saves when the document was never loaded', async () => {
        const fetchMock = vi.fn(); vi.stubGlobal('fetch', fetchMock);
        expect(await useMemoryStore.getState().saveEntries([])).toBe(false);
        expect(fetchMock).not.toHaveBeenCalled();
    });
});

it('adapts SQLite entry title and timestamps without dropping its identity or metadata', async () => {
    const fetchMock = vi.fn().mockResolvedValueOnce(response({ ...doc('saved'), entries: [{ id: 'm', category: 'SEMANTIC', title: 'A title', content: 'old', source: 'USER', updatedAt: '2026-10-06', keywords: 'hint' }] })).mockResolvedValueOnce(response(doc('edited', 2)));
    vi.stubGlobal('fetch', fetchMock);
    await useMemoryStore.getState().loadFile();
    expect(useMemoryStore.getState().entries[0].timestamp).toBe('2026-10-06');
    await useMemoryStore.getState().saveEntries([...useMemoryStore.getState().entries, { category: 'semantic', content: 'new content', source: 'USER', timestamp: 'now' }]);
    const body = JSON.parse(fetchMock.mock.calls[1][1].body);
    expect(body.entries[0]).toEqual({ id: 'm', category: 'SEMANTIC', title: 'A title', content: 'old', source: 'USER', keywords: 'hint' });
    expect(body.entries[1]).toEqual({ category: 'semantic', title: 'new content', content: 'new content', source: 'USER', keywords: null });
});

describe('memory document concurrency', () => {
    it('drops superseded reads and queues only the newest same-scope read behind a write', async () => {
        let finishSave!: (value: unknown) => void;
        let finishStale!: (value: unknown) => void;
        const request = vi.fn()
            .mockResolvedValueOnce(response(doc('initial')))
            .mockImplementationOnce(() => new Promise(resolve => { finishStale = resolve; }))
            .mockImplementationOnce(() => new Promise(resolve => { finishSave = resolve; }))
            .mockResolvedValueOnce(response(doc('external', 5)));
        vi.stubGlobal('fetch', request);
        const { loadFile, saveRaw } = useMemoryStore.getState();
        await loadFile();
        const stale = loadFile();
        const write = saveRaw('draft');
        const older = loadFile();
        const newer = loadFile();
        expect(await saveRaw('duplicate')).toBe(false);
        expect(request).toHaveBeenCalledTimes(3);
        finishSave(response(doc('saved', 4)));
        expect(await write).toBe(true);
        expect(await older).toBeNull();
        expect(await newer).toMatchObject({ content: 'external' });
        finishStale(response({}, 500));
        expect(await stale).toBeNull();
        expect(request).toHaveBeenCalledTimes(4);
        expect(useMemoryStore.getState()).toMatchObject({ content: 'external', revision: 5, saving: false, loading: false, error: null });
    });

    it.each(['headers', 'body'])('expires a stalled PUT %s and releases the queued read without hiding the warning', async stage => {
        vi.useFakeTimers();
        try {
            const request = vi.fn().mockResolvedValueOnce(response(doc('initial')))
                .mockImplementationOnce((_url, { signal }: RequestInit) => {
                    const pending = new Promise((_resolve, reject) => {
                        signal?.addEventListener('abort', () => reject(new Error('aborted')), { once: true });
                    });
                    return stage === 'headers' ? pending : Promise.resolve({ ok: true, status: 200, json: () => pending });
                }).mockResolvedValueOnce(response(doc('restored', 8)));
            vi.stubGlobal('fetch', request);
            const { loadFile, saveRaw } = useMemoryStore.getState();
            await loadFile();
            const write = saveRaw('pending');
            const read = loadFile();
            await vi.advanceTimersByTimeAsync(15_000);
            expect(await write).toBe(false);
            expect(await read).toMatchObject({ revision: 8 });
            expect(request).toHaveBeenCalledTimes(3);
            expect(useMemoryStore.getState().error).toContain('保存超时，结果未确认');
            expect(vi.getTimerCount()).toBe(0);
        } finally {
            vi.useRealTimers();
        }
    });
});
