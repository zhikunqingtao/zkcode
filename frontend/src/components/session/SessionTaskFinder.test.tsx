import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { SessionTaskFinder } from './SessionTaskFinder';

afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
});

const group = (status: string, label: string, title: string) => ({
    label, status, tasks: [{ sessionId: title, title, status, folderName: '工作目录', updatedAt: '2026-12-19', hint: label }],
});
const response = (...groups: ReturnType<typeof group>[]) => new Response(JSON.stringify({ groups }));
const open = () => fireEvent.click(screen.getByRole('button', { name: '按任务状态查找' }));

it('loads by explicit request, filters locally by status, delegates search to the service and drops superseded results', async () => {
    let resolve!: (value: Response) => void;
    const run = group('RUNNING', '进行中', '图片编辑');
    const pending = group('ACTION_REQUIRED', '待处理', '资料检查');
    const fetch = vi.fn().mockResolvedValueOnce(response(pending, run))
        .mockReturnValueOnce(new Promise<Response>(r => { resolve = r; }))
        .mockResolvedValueOnce(response(group('RUNNING', '进行中', '命中要求')));
    vi.stubGlobal('fetch', fetch);
    render(<SessionTaskFinder sessionId="图片编辑" onSelect={vi.fn()} />);
    expect(fetch).not.toHaveBeenCalled();
    open();
    expect(await screen.findByText('资料检查')).toBeVisible();
    fireEvent.click(screen.getByRole('button', { name: '进行中' }));
    expect(screen.queryByText('资料检查')).toBeNull();
    expect(screen.getByText('图片编辑').closest('button')).toHaveAttribute('aria-current', 'true');
    expect(fetch).toHaveBeenCalledTimes(1);
    const input = screen.getByRole('searchbox');
    fireEvent.change(input, { target: { value: '旧' } });
    await act(async () => { await new Promise(r => setTimeout(r, 300)); });
    fireEvent.change(input, { target: { value: ' 数据 & 研究 ' } });
    expect(fetch.mock.calls[1][1].signal.aborted).toBe(true);
    await screen.findByText('命中要求');
    expect(fetch.mock.calls[2][0]).toBe('/api/workbench/tasks?' + new URLSearchParams({ query: '数据 & 研究' }));
    await act(async () => resolve(response(run)));
    expect(screen.queryByText('图片编辑')).toBeNull();
});

it('distinguishes malformed responses from an empty history and supports retry', async () => {
    const fetch = vi.fn().mockResolvedValueOnce(new Response('{"groups":[{}]}')).mockResolvedValueOnce(response());
    vi.stubGlobal('fetch', fetch);
    render(<SessionTaskFinder sessionId={null} onSelect={vi.fn()} />);
    open();
    await screen.findByRole('alert');
    fireEvent.click(screen.getByRole('button', { name: '刷新任务状态' }));
    expect(await screen.findByText('未找到相符的任务。')).toBeVisible();
});
