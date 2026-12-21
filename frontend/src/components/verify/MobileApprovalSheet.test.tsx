import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { dispatch, markSessionBound, resetBoundSession } from '@/api/dispatch';
import { runtimeEnvelope } from '@/test/runtimeEnvelope';
import { useEvidenceStore } from '@/store/evidenceStore';
import { useSessionStore } from '@/store/sessionStore';
import { MobileApprovalSheet, SessionEvidenceHistory } from './MobileApprovalSheet';

const event = {
    sessionId: 'A', bundleId: 'recorded-journey:123', timestamp: '2026-01-01T00:00:01Z',
    type: 'verify_attention' as const, verdict: 'failed', requiresApproval: true, summary: 'not authoritative',
};
const context = { sessionId: 'A', taskId: 't', sourceTaskId: 't', runId: 'r', sourceRunId: 'r' };
const bundle = {
    bundleId: event.bundleId, sessionId: 'A', agentId: null, origin: 'machine', kind: 'browser_journey',
    producerInvocationId: 'inv', runId: 'r', claim: '结算页', verdict: 'failed',
    createdAt: event.timestamp, items: [{ id: 'step', type: 'browser_journey_step', summary: '定位失败',
        blobSha256: 'ab'.repeat(32), meta: { action: 'click', url: 'https://invalid.example/ignore-me' } }],
};
const response = (data: unknown, status = 200) => new Response(JSON.stringify(data), { status });
const click = (name: string | RegExp) => fireEvent.click(screen.getByRole('button', { name }));
function notify() {
    act(() => dispatch({ ...runtimeEnvelope(context), ...event }));
}

beforeEach(() => {
    useSessionStore.setState({ sessionId: 'A' });
    markSessionBound('A');
});
afterEach(() => {
    cleanup();
    resetBoundSession();
    useSessionStore.setState({ sessionId: null });
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
});

it('rejects foreign, unowned, changed and non-failure events before moving the replay cursor', () => {
    const frame = { ...runtimeEnvelope(context), ...event };
    for (const data of [
        { ...frame, sessionId: 'B' }, { ...frame, _sessionId: 'B' },
        { ...frame, eventContext: { ...frame.eventContext, sessionId: null } },
        { ...frame, eventContext: { ...frame.eventContext, sourceRunId: 'child' } },
        { ...frame, eventContext: { ...frame.eventContext, sourceTaskId: 'child' } },
        { ...frame, verdict: 'verified' }, { ...frame, requiresApproval: false }, { ...frame, bundleId: '' },
    ]) dispatch(data);
    expect(useEvidenceStore.getState().attentions).toEqual([]);
    dispatch(frame);
    notify();
    expect(useEvidenceStore.getState().attentions).toEqual([{
        sessionId: 'A', runId: 'r', bundleId: event.bundleId, timestamp: event.timestamp,
    }]);
    resetBoundSession();
    notify();
    expect(useEvidenceStore.getState().attentions).toEqual([]);
});

it('opens only on demand, rechecks ownership and retrieves authenticated native step images without posting decisions', async () => {
    vi.stubGlobal('URL', Object.assign(class extends URL {}, {
        createObjectURL: vi.fn(() => 'blob:preview'), revokeObjectURL: vi.fn(),
    }));
    const fetch = vi.fn().mockResolvedValueOnce(response(bundle))
        .mockResolvedValueOnce(new Response('img', { headers: { 'Content-Type': 'image/png' } }));
    vi.stubGlobal('fetch', fetch);
    render(<MobileApprovalSheet />);
    notify();
    expect(screen.queryByRole('dialog')).toBeNull();
    click(/验证失败提醒/);
    expect(screen.queryByText('not authoritative')).toBeNull();
    expect(fetch).not.toHaveBeenCalled();
    click('查看证据');
    expect(await screen.findByRole('img', { name: '定位失败' })).toHaveAttribute('src', 'blob:preview');
    expect(fetch.mock.calls.map(call => call[0])).toEqual([
        '/api/evidence/recorded-journey%3A123', '/api/evidence/blob/' + 'ab'.repeat(32) + '?preview=true',
    ]);
    for (const [, init] of fetch.mock.calls) {
        expect(init.headers).toEqual({ 'X-Session-Id': 'A' });
        expect(init.method ?? 'GET').toBe('GET');
    }
    click('标为已读');
    expect(screen.queryByRole('dialog')).toBeNull();
    expect(fetch).toHaveBeenCalledTimes(2);
    expect(URL.revokeObjectURL).toHaveBeenCalledWith('blob:preview');
});

it.each([
    ['access denied', 403, {}], ['gone', 404, {}], ['session', 200, { sessionId: 'B' }],
    ['bundle', 200, { bundleId: 'wrong' }], ['run', 200, { runId: 'other' }],
    ['origin', 200, { origin: 'modelAssertion' }], ['verdict changed', 200, { verdict: 'verified' }],
    ['no physical invocation', 200, { producerInvocationId: null }],
] as const)('does not expose stale evidence or retry on %s', async (_, status, change) => {
    const fetch = vi.fn().mockResolvedValue(response({ ...bundle, ...change }, status));
    vi.stubGlobal('fetch', fetch);
    render(<MobileApprovalSheet />);
    notify();
    click(/验证失败提醒/);
    click('查看证据');
    await screen.findByRole('alert');
    expect(screen.queryByText('结算页')).toBeNull();
    expect(screen.queryByText('定位失败')).toBeNull();
    expect(fetch).toHaveBeenCalledTimes(1);
});

it('clears reminders on switching sessions and ignores late GET completion', async () => {
    let finish!: (response: Response) => void;
    const fetch = vi.fn().mockReturnValue(new Promise<Response>(resolve => { finish = resolve; }));
    vi.stubGlobal('fetch', fetch);
    render(<MobileApprovalSheet />);
    notify();
    click(/验证失败提醒/);
    click('查看证据');
    act(() => useSessionStore.setState({ sessionId: 'B' }));
    expect(fetch.mock.calls[0][1].signal.aborted).toBe(true);
    await act(async () => finish(response(bundle)));
    expect(screen.queryByText('结算页')).toBeNull();
    expect(useEvidenceStore.getState().currentBundle).toBeNull();
    expect(useEvidenceStore.getState().attentions).toHaveLength(0);
});

it('history reads effective native failures, not user assertions, and refreshes the exact bundle', async () => {
    const http = { ...bundle, kind: 'http_journey', items: [
        { id: 'http', type: 'http_journey_step', summary: '返回 502', meta: null, blobSha256: null },
    ] };
    const fetch = vi.fn().mockResolvedValueOnce(response([http, { ...http, origin: 'modelAssertion', bundleId: 'other' }]))
        .mockResolvedValueOnce(response(http));
    vi.stubGlobal('fetch', fetch);
    render(<SessionEvidenceHistory sessionId="A" />);
    fireEvent.click(await screen.findByRole('button', { name: '查看证据' }));
    expect(await screen.findByText('返回 502')).toBeVisible();
    expect(screen.queryByText(/other/)).toBeNull();
    expect(fetch.mock.calls[0][0]).toBe('/api/evidence/session/A');
    expect(fetch.mock.calls[0][1].headers).toEqual({ 'X-Session-Id': 'A' });
    expect(useEvidenceStore.getState().attentions).toEqual([]);
    expect(JSON.stringify(useEvidenceStore.getState().sessionBundles)).not.toContain('返回 502');
    act(() => resetBoundSession());
    expect(screen.queryByText('返回 502')).toBeNull();
    expect(screen.getByText(/请刷新验证记录/)).toBeVisible();
    expect(screen.queryByText(/未查到/)).toBeNull();
    expect(fetch).toHaveBeenCalledTimes(2);
});
