import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { DeliveryFiles } from './DeliveryFiles';

const desktop = vi.hoisted(() => ({ isDesktop: true }));
vi.mock('@/hooks/useResponsive', () => ({ useResponsive: () => desktop }));

function mount() {
    render(<DeliveryFiles sessionId="project/1" delivery={{
        stale: true,
        files: [{ filePath: '/data/文 档.xlsx', relativePath: '文 档.xlsx', primary: true, verified: false, fileSize: 42, state: 'stale', mismatchDetail: 'ARTIFACT_CONTENT_CHANGED' }],
        unavailable: [{ relativePath: 'removed.html', state: 'deleted' }, { relativePath: 'lost.docx', state: 'missing' }],
    }} />);
}

afterEach(() => {
    desktop.isDesktop = true;
    cleanup();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
});

it('only reveals after a user gesture and handles a changed or missing office file', async () => {
    const fetch = vi.fn()
        .mockResolvedValueOnce(new Response(null, { status: 415 }))
        .mockResolvedValueOnce(new Response(JSON.stringify({ revealed: true })))
        .mockResolvedValueOnce(new Response(null, { status: 404 }));
    vi.stubGlobal('fetch', fetch);
    const writeText = vi.fn().mockResolvedValue(undefined);
    vi.stubGlobal('navigator', { clipboard: { writeText }, userAgent: 'Macintosh' });
    mount();
    expect(screen.getByText(/XLSX.*42 B/)).toBeVisible();
    expect(screen.getByText(/removed.html.*已删除/)).toBeVisible();
    expect(screen.getByText(/lost.docx.*已移动或删除/)).toBeVisible();
    expect(fetch).not.toHaveBeenCalled();
    fireEvent.click(screen.getByText('复制路径'));
    expect(await screen.findByText('已复制路径')).toBeVisible();
    expect(writeText).toHaveBeenCalledWith('/data/文 档.xlsx');
    fireEvent.click(screen.getByText(/内容已变化/));
    expect(await screen.findByText(/不支持在线预览/)).toBeVisible();
    fireEvent.click(screen.getByText('在文件夹中显示'));
    expect(await screen.findByText(/已请求文件管理器/)).toBeVisible();
    expect(fetch).toHaveBeenLastCalledWith('/api/sessions/project%2F1/files/reveal', expect.objectContaining({
        method: 'POST', headers: {
            'X-Session-Id': 'project/1', 'Content-Type': 'application/json', 'X-Zhikun-User-Gesture': 'reveal-file',
        }, body: JSON.stringify({ path: '/data/文 档.xlsx' }),
    }));
    fireEvent.click(screen.getByText('在文件夹中显示'));
    expect(await screen.findByText(/原路径已找不到文件/)).toBeVisible();
});

it.each([[false, 'Chrome'], [true, 'Android']] as const)('keeps desktop actions out of mobile views', (wide, userAgent) => {
    desktop.isDesktop = wide;
    vi.stubGlobal('navigator', { userAgent });
    mount();
    expect(screen.queryByText('在文件夹中显示')).toBeNull();
    expect(screen.getByText('复制路径')).toBeVisible();
});
