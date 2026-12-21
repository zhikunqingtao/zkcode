import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { useSessionStore } from '@/store/sessionStore';
import { useEvidenceStore } from '@/store/evidenceStore';
import { ActivityCardL2 } from './ActivityCardL2';
import { ActivityCardL3 } from './ActivityCardL3';

const activity = {
    sessionId: 's', id: 'tool:r:check', runId: 'r', invocationId: 'first', status: 'completed' as const,
    operationType: 'command_execute' as const, changedFiles: [], timestamp: 1, summary: 'Bash · 调用完成',
    evidenceItemStatus: 'pass' as const, evidenceVerdict: 'failed', evidenceBundleId: 'bundle',
};
const view = { activity, onApprove: vi.fn(), onReject: vi.fn() };
function bundle(runId: string) {
    return Response.json({ bundleId: 'bundle', sessionId: 's', runId, origin: 'machine',
        kind: 'engineering_verification', verdict: 'failed', createdAt: 'now', items: [
            { id: '1', type: 'engineering_check', summary: 'typecheck: pass' },
            { id: '2', type: 'engineering_check', summary: 'lint: fail' },
        ] });
}
beforeEach(() => {
    useSessionStore.setState({ sessionId: 's' });
    vi.stubGlobal('fetch', vi.fn());
});
afterEach(() => { cleanup(); vi.unstubAllGlobals(); useSessionStore.setState({ sessionId: null }); });

it('reads mixed results on demand only, without replaying a check or changing shared evidence', async () => {
    vi.mocked(fetch).mockResolvedValueOnce(bundle('r'));
    const previous = useEvidenceStore.getState().currentBundle;
    render(<ActivityCardL2 {...view} isVisible onViewDetails={vi.fn()} />);
    expect(screen.getByText('本项检查 · 通过')).toBeVisible();
    expect(screen.getByText('整组证据 · failed')).toBeVisible();
    expect(fetch).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole('button', { name: '查看证据 · bundle' }));
    expect(await screen.findByText('lint: fail')).toBeVisible();
    expect(screen.getByText('typecheck: pass')).toBeVisible();
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(fetch).toHaveBeenCalledWith('/api/evidence/bundle', expect.objectContaining({ headers: { 'X-Session-Id': 's' } }));
    expect(useEvidenceStore.getState().currentBundle).toBe(previous);
});

it('rejects a receipt from a different Run in the same session', async () => {
    vi.mocked(fetch).mockResolvedValueOnce(bundle('other'));
    render(<ActivityCardL2 {...view} isVisible onViewDetails={vi.fn()} />);
    fireEvent.click(screen.getByRole('button', { name: '查看证据 · bundle' }));
    expect(await screen.findByText(/证据与此运行记录不匹配/)).toBeVisible();
    expect(screen.queryByText('lint: fail')).not.toBeInTheDocument();
});

it('never displays a terminal historical command as still running', () => {
    render(<ActivityCardL3 {...view} onClose={vi.fn()} />);
    expect(screen.getByText(/历史活动仅保留执行摘要/)).toBeVisible();
    expect(screen.queryByText(/等待命令执行完成/)).not.toBeInTheDocument();
});
