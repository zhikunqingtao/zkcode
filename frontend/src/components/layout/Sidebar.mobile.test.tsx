import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { SidebarTabContent } from './Sidebar';
import { activateSessionCandidate } from '@/services/sessionActivation';
import { useSessionStore } from '@/store/sessionStore';

vi.mock('@/services/sessionActivation', () => ({ activateSessionCandidate: vi.fn() }));
beforeEach(() => {
    localStorage.clear();
    vi.clearAllMocks();
    useSessionStore.setState({ sessionId: 'old' });
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true, json: async () => ({
        sessions: [{ id: 'target', title: '目标会话', model: 'test', workingDirectory: '/workspace', updatedAt: new Date().toISOString(), messageCount: 1 }],
        hasMore: false,
        groups: [{ status: 'REVIEWABLE', label: '待查看', tasks: [{ sessionId: 'target', title: '目标会话', folderName: 'workspace', status: 'REVIEWABLE', updatedAt: new Date().toISOString(), hint: '' }] }],
    }) }));
});
afterEach(() => vi.unstubAllGlobals());

it('移动列表在同一行显示返回、标题和数量', async () => {
    const onBack = vi.fn();
    const { rerender } = render(<SidebarTabContent activeTab="sessions" onBack={onBack} />);
    await screen.findByText('目标会话');
    const label = screen.getByText('会话', { exact: true });
    expect(label.parentElement).toContainElement(screen.getByRole('button', { name: '返回' }));
    expect(label.parentElement).toHaveTextContent('1');
    fireEvent.click(screen.getByRole('button', { name: '返回' }));
    expect(onBack).toHaveBeenCalledOnce();
    rerender(<SidebarTabContent activeTab="sessions" onCollapse={() => {}} />);
    expect(screen.queryByRole('button', { name: '返回' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: '收起整个对话列表' })).toBeInTheDocument();
});

it('会话列表加载中仍可返回', () => {
    vi.stubGlobal('fetch', vi.fn(() => new Promise(() => {})));
    const onBack = vi.fn();
    render(<SidebarTabContent activeTab="sessions" onBack={onBack} />);
    fireEvent.click(screen.getByRole('button', { name: '返回' }));
    expect(onBack).toHaveBeenCalledOnce();
});

it('会话选择仅在当前会话或成功激活时返回聊天', async () => {
    const onSessionActivated = vi.fn();
    render(<SidebarTabContent activeTab="sessions" onSessionActivated={onSessionActivated} />);
    const target = await screen.findByText('目标会话');
    vi.mocked(activateSessionCandidate).mockResolvedValue({ status: 'failed', sessionId: 'target', error: new Error('连接失败') });
    fireEvent.click(target);
    await waitFor(() => expect(activateSessionCandidate).toHaveBeenCalledTimes(1));
    expect(onSessionActivated).not.toHaveBeenCalled();
    vi.mocked(activateSessionCandidate).mockResolvedValue({ status: 'superseded', sessionId: 'target' });
    fireEvent.click(target);
    await waitFor(() => expect(activateSessionCandidate).toHaveBeenCalledTimes(2));
    expect(onSessionActivated).not.toHaveBeenCalled();
    vi.mocked(activateSessionCandidate).mockResolvedValue({ status: 'activated', sessionId: 'target' });
    fireEvent.click(target);
    await waitFor(() => expect(onSessionActivated).toHaveBeenCalledTimes(1));
    act(() => useSessionStore.setState({ sessionId: 'target' }));
    await waitFor(() => expect(screen.getByText('目标会话')).toBeInTheDocument());
    fireEvent.click(target);
    await waitFor(() => expect(onSessionActivated).toHaveBeenCalledTimes(2));
    expect(activateSessionCandidate).toHaveBeenCalledTimes(3);
});

it('任务状态查找复用会话激活，失败保持可见，成功后回聊天', async () => {
    const onSessionActivated = vi.fn();
    render(<SidebarTabContent activeTab="sessions" onSessionActivated={onSessionActivated} />);
    await screen.findByText('目标会话');
    expect(vi.mocked(fetch).mock.calls.some(([path]) => String(path).includes('/workbench/tasks'))).toBe(false);
    fireEvent.click(screen.getByRole('button', { name: '按任务状态查找' }));
    const result = await screen.findByRole('button', { name: /目标会话.*workspace/ });
    vi.mocked(activateSessionCandidate).mockResolvedValueOnce({ status: 'failed', sessionId: 'target', error: new Error('连接失败') })
        .mockResolvedValueOnce({ status: 'activated', sessionId: 'target' });
    fireEvent.click(result);
    expect(await screen.findByRole('alert')).toHaveTextContent('未能切换会话');
    expect(onSessionActivated).not.toHaveBeenCalled();
    fireEvent.click(result);
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
    expect(onSessionActivated).toHaveBeenCalledOnce();
    expect(activateSessionCandidate).toHaveBeenLastCalledWith('target');
});
