import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { useSessionStore } from '@/store/sessionStore';
import { SessionToolControls } from './SessionToolControls';

const list = (name: string, enabled = true) => Response.json({ tools: [{ name, description: 'description', enabled }] });
const open = () => fireEvent.click(screen.getByText('会话工具开关'));

beforeEach(() => {
    useSessionStore.setState({ sessionId: 'a' });
    vi.stubGlobal('fetch', vi.fn());
});
afterEach(() => { cleanup(); vi.unstubAllGlobals(); useSessionStore.setState({ sessionId: null }); });

it('explains deployment gates and only lists shared writers enabled in this session', async () => {
    const tools = ['Agent', 'Read', 'Edit', 'Write', 'Bash'].map(name => ({
        name, description: 'description', enabled: name !== 'Write',
    }));
    vi.mocked(fetch).mockResolvedValueOnce(Response.json({ tools, sharedWorkspace: 'ZK_SHARED_WORKSPACE_ENABLED' }))
        .mockResolvedValueOnce(Response.json({ tools, sharedWorkspace: 'READY' }));
    render(<SessionToolControls sessionId="a" />);
    open();
    expect(await screen.findByText(/ZK_SHARED_WORKSPACE_ENABLED/)).toBeVisible();
    fireEvent.click(screen.getByText('刷新工具'));
    expect(await screen.findByText(/共享写入可用（Edit）/)).toHaveTextContent('writePaths');
});

it('reads on demand and never shows an unconfirmed state change as successful', async () => {
    vi.mocked(fetch).mockResolvedValueOnce(list('Read')).mockResolvedValueOnce(Response.json({ tool: 'Read', enabled: false }))
        .mockResolvedValueOnce(list('Read')).mockResolvedValueOnce(list('Read', false));
    render(<SessionToolControls sessionId="a" />);
    expect(fetch).not.toHaveBeenCalled();
    open();
    const read = await screen.findByRole('checkbox', { name: '允许使用 Read' });
    fireEvent.click(read);
    expect(await screen.findByRole('alert')).toHaveTextContent('开关结果未确认');
    expect(vi.mocked(fetch).mock.calls[1]).toMatchObject(['/api/tools/Read', {
        method: 'PATCH', body: JSON.stringify({ sessionId: 'a', enabled: false }),
    }]);
    fireEvent.click(screen.getByText('刷新工具'));
    expect(await screen.findByRole('checkbox')).not.toBeChecked();
    expect(fetch).toHaveBeenCalledTimes(4);
});

it('drops late catalogs after switching the session', async () => {
    let finish!: (response: Response) => void;
    vi.mocked(fetch).mockImplementationOnce(() => new Promise(resolve => { finish = resolve; }))
        .mockResolvedValueOnce(list('Bash'));
    const view = render(<SessionToolControls key="a" sessionId="a" />);
    open();
    await screen.findByText('正在核对工具开关…');
    act(() => useSessionStore.setState({ sessionId: 'b' }));
    view.rerender(<SessionToolControls key="b" sessionId="b" />);
    open();
    await screen.findByText('Bash');
    await act(async () => finish(list('Read')));
    expect(screen.queryByText('Read')).not.toBeInTheDocument();
    expect(screen.getByText('Bash')).toBeVisible();
});
