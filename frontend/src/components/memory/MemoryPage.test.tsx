import { useSessionStore } from '@/store/sessionStore';
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { useMemoryStore } from '@/store/memoryStore';
import { useProjectStore } from '@/store/projectStore';
import { MemoryPage } from './MemoryPage';

const documentOf = (text: string, revision: number) => ({
    content: text, revision, updatedAt: null, maxSize: 100000,
    entries: [{ id: 'm1', source: 'USER', category: 'semantic', content: text, title: 'A', timestamp: '2026-12-12' }],
});
const response = (body: unknown, status = 200) => ({ ok: status === 200, status, json: async () => body });
const request = vi.fn();
const projects = useProjectStore.getState();
const save = () => screen.getAllByRole('button', { name: '保存记忆' })[0];
const card = () => screen.getByLabelText('记忆条目 1 内容');
const raw = () => screen.getByLabelText('记忆文件内容');
const change = (input: HTMLElement, value: string) => fireEvent.change(input, { target: { value } });
const body = () => JSON.parse(request.mock.calls.at(-1)![1].body);
const refresh = () => fireEvent.click(screen.getByLabelText('刷新记忆'));
function defer() {
    let resolve!: (value: unknown) => void;
    request.mockImplementationOnce(() => new Promise(done => { resolve = done; }));
    return (text: string, revision: number, status = 200) => act(async () => resolve(response(documentOf(text, revision), status)));
}

beforeEach(() => {
    useMemoryStore.setState(useMemoryStore.getInitialState());
    useProjectStore.setState({ loadProjects: async () => {}, projects: [{ name: '项目', id: 'p1', workspaceRoot: '/project', createdAt: '' }] });
    vi.spyOn(window, 'confirm').mockReturnValue(true);
    vi.stubGlobal('fetch', request.mockReset().mockResolvedValueOnce(response(documentOf('old', 3))));
});
afterEach(() => {
    cleanup();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    useProjectStore.setState(projects);
});

async function mount(mode = 'cards') {
    const view = render(<MemoryPage onClose={() => {}} />);
    await screen.findByDisplayValue('old');
    if (mode === 'raw') fireEvent.click(screen.getByRole('tab', { name: '整篇' }));
    return view;
}

it.each(['cards','raw'])('keeps a %s draft on external refresh and submits its actual revision', async mode => {
    await mount(mode);
    const input = mode === 'cards' ? card : raw;
    const finish = defer();
    change(input(), 'draft');
    refresh();
    change(input(), 'later draft');
    await finish('external', 6);
    expect(input()).toHaveValue('later draft');
    expect(useMemoryStore.getState().revision).toBe(6);
    request.mockResolvedValueOnce(response({}, 409));
    fireEvent.click(save());
    await screen.findByRole('alert');
    expect(body().expectedRevision).toBe(3);
    expect(input()).toHaveValue('later draft');
    const failed = defer();
    refresh();
    await failed('', 0, 500);
    expect(input()).toHaveValue('later draft');
    expect(save()).toBeDisabled();
    const resolved = defer();
    refresh();
    await resolved('external', 6);
    expect(input()).toHaveValue('external');
    expect(useMemoryStore.getState().conflict).toBe(false);
});

it.each(['cards','raw'])('retains edits during %s save, then advances that draft to its own acknowledged revision', async mode => {
    await mount(mode);
    const input = mode === 'cards' ? card : raw;
    const finish = defer();
    change(input(), 'draft');
    fireEvent.click(save());
    expect(screen.getByRole('tab', { name: '卡片' })).toBeDisabled();
    expect(screen.getByLabelText('记忆范围')).toBeDisabled();
    change(input(), 'old');
    await finish('normalized', 5);
    expect(input()).toHaveValue('old');
    expect(useMemoryStore.getState().dirty).toBe(true);
    request.mockResolvedValueOnce(response(documentOf('canonical', 9)));
    fireEvent.click(save());
    await screen.findByRole('status');
    expect(body().expectedRevision).toBe(5);
    expect(input()).toHaveValue('canonical');
    expect(save()).toBeDisabled();
});

it('does not let the previous editor advance a reopened draft', async () => {
    const first = await mount('raw');
    const finish = defer();
    change(raw(), 'pending');
    fireEvent.click(save());
    first.unmount();
    request.mockResolvedValueOnce(response(documentOf('newer', 7)));
    render(<MemoryPage onClose={() => {}} />);
    change(card(), 'reopened draft');
    expect(request).toHaveBeenCalledTimes(2);
    await finish('pending', 6);
    await waitFor(() => expect(useMemoryStore.getState().revision).toBe(7));
    expect(card()).toHaveValue('reopened draft');
    request.mockResolvedValueOnce(response({}, 409));
    fireEvent.click(save());
    await screen.findByRole('alert');
    expect(body().expectedRevision).toBe(3);
});

it('keeps project and global drafts isolated even when an old refresh arrives late', async () => {
    await mount();
    const stale = defer();
    refresh();
    change(card(), 'draft');
    vi.mocked(window.confirm).mockReturnValueOnce(false);
    change(screen.getByLabelText('记忆范围'), '/project');
    expect(card()).toHaveValue('draft');
    request.mockResolvedValueOnce(response(documentOf('project', 11)));
    change(screen.getByLabelText('记忆范围'), '/project');
    await screen.findByDisplayValue('project');
    await stale('stale', 4);
    expect(card()).toHaveValue('project');
    change(card(), 'updated project');
    request.mockResolvedValueOnce(response(documentOf('updated project', 14)));
    fireEvent.click(save());
    await screen.findByRole('status');
    expect(body()).toMatchObject({ scope: 'project', projectPath: '/project', expectedRevision: 11 });
});

it('targets the bound project on open and protects a previous project draft on session change', async () => {
    const session = useSessionStore.getState();
    try {
        useSessionStore.setState({ sessionId: 'A', workingDirectory: '/workspace/a' });
        const view = await mount();
        expect(screen.getByLabelText('记忆范围')).toHaveValue('/workspace/a');
        expect(request.mock.calls[0][0]).toContain('scope=project&projectPath=%2Fworkspace%2Fa');
        change(card(), 'uncommitted A');
        request.mockResolvedValueOnce(response(documentOf('old', 3)));
        await act(async () => useSessionStore.getState().resumeSession('B', '/workspace/b'));
        expect(screen.getByText(/正在编辑其他项目/)).toBeVisible();
        expect(card()).toHaveValue('uncommitted A');
        expect(useMemoryStore.getState().projectPath).toBe('/workspace/a');
        view.unmount();
        request.mockResolvedValueOnce(response(documentOf('B', 8)));
        render(<MemoryPage onClose={() => {}} />);
        await screen.findByDisplayValue('B');
        expect(screen.getByLabelText('记忆范围')).toHaveValue('/workspace/b');
        request.mockResolvedValueOnce(response({ ...documentOf('preferences', 3), globalPreferencesEnabled: true }));
        change(screen.getByLabelText('记忆范围'), 'global');
        expect(await screen.findByText(/全局偏好已开启/)).toBeVisible();
        expect(screen.getByText('用户保存')).toBeVisible();
    } finally {
        cleanup();
        useSessionStore.setState(session);
    }
});
