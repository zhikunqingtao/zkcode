import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { useAnomalyStore } from '@/store/anomalyStore';
import { useSessionStore } from '@/store/sessionStore';
import type { AnomalyEvent } from '@/types/apos';
import { AnomalyAlertPanel } from './AnomalyAlertPanel';

const target = { sessionId: 'session-1', swarmId: 'team-1', workerId: 'worker-1', runId: 'run-1' };
const event: AnomalyEvent = {
    ...target, id: 'alert-1', workerName: '审阅员', ruleId: 'loop_detection', severity: 'error',
    message: '操作重复', detectedAt: 123, resolvedAt: null, resolution: null,
};
const accepted = { ...target, status: 'cancelling', cancelRequested: true, auditRecorded: true, cleanupStatus: 'pending' };
const post = vi.fn<typeof fetch>();
const abort = () => screen.getByRole('button', { name: '中止 Worker' });
const ignore = () => screen.getByRole('button', { name: '忽略' });
const state = useAnomalyStore.getState;

beforeEach(() => {
    vi.stubGlobal('fetch', post);
    useSessionStore.setState({ sessionId: target.sessionId });
    useAnomalyStore.setState({ activeAnomalies: [event], resolvedHistory: [], cooldownMap: new Map() });
});

afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    post.mockReset();
    useSessionStore.setState({ sessionId: null });
    useAnomalyStore.setState({ activeAnomalies: [], resolvedHistory: [], cooldownMap: new Map() });
});

it('只在收到匹配的中止受理回执后处理告警，受理不代表清理完成', async () => {
    let finish!: (value: Response) => void;
    post.mockImplementationOnce(() => new Promise(resolve => { finish = resolve; }));
    render(<AnomalyAlertPanel />);
    fireEvent.click(abort());
    expect(screen.getByRole('button', { name: '正在请求中止…' })).toBeDisabled();
    fireEvent.click(ignore());
    expect(state().activeAnomalies).toHaveLength(1);
    expect(post).toHaveBeenCalledExactlyOnceWith('/api/swarm/team-1/worker/worker-1/abort', expect.objectContaining({
        method: 'POST', redirect: 'error', headers: expect.objectContaining({ 'X-Session-Id': target.sessionId }),
    }));
    expect(JSON.parse(String(post.mock.calls[0][1]?.body))).toEqual({
        sessionId: target.sessionId, runId: target.runId, reason: 'user_abort', triggeredBy: 'anomaly_alert',
    });
    finish(Response.json(accepted));
    expect(await screen.findByRole('status')).toHaveTextContent('已受理中止请求');
    expect(screen.queryByText('操作重复')).not.toBeInTheDocument();
    expect(state().resolvedHistory[0].resolution).toBe('abort');
});

it.each([
    [403, {}, '无权'],
    [404, {}, '不存在'],
    [409, {}, '已变化'],
    [500, accepted, 'HTTP 500'],
    [503, { code: 'TASK_CANCELLATION_PERSISTENCE_PENDING' }, '尚未保存'],
    [503, { code: 'WORKER_ABORT_AUDIT_UNCONFIRMED' }, '审计未确认'],
    [202, accepted, 'HTTP 202'],
    [200, { ...accepted, sessionId: 'other' }, '不匹配'],
    [200, { ...accepted, workerId: 'other' }, '不匹配'],
    [200, { ...accepted, swarmId: 'other' }, '不匹配'],
    [200, { ...accepted, runId: 'other' }, '不匹配'],
    [200, { ...accepted, cancelRequested: false, status: 'cancelled' }, '未确认受理'],
    [200, { ...accepted, status: 'succeeded' }, '未确认受理'],
    [200, { ...accepted, status: 'needsAttention' }, '未确认受理'],
    [200, { ...accepted, cleanupStatus: 'unconfirmed' }, '清理未确认'],
    [200, { ...accepted, auditRecorded: false }, '审计未确认'],
    [200, null, '回执缺失'],
] as const)('HTTP %i 或异常回执 %o 不移除告警，不重发', async (status, body, message) => {
    post.mockResolvedValueOnce(body ? Response.json(body, { status }) : new Response('not JSON'));
    render(<AnomalyAlertPanel />);
    fireEvent.click(abort());
    expect(await screen.findByRole('alert')).toHaveTextContent(message);
    expect(state().activeAnomalies).toHaveLength(1);
    expect(state().resolvedHistory).toHaveLength(0);
    expect(post).toHaveBeenCalledTimes(1);
});

it('网络失败只提示未知，忽略告警不会重发中止', async () => {
    post.mockRejectedValueOnce(new Error('offline'));
    render(<AnomalyAlertPanel />);
    fireEvent.click(abort());
    expect(await screen.findByRole('alert')).toHaveTextContent('中止结果未知');
    fireEvent.click(ignore());
    expect(state().resolvedHistory[0].resolution).toBe('dismiss');
    expect(post).toHaveBeenCalledTimes(1);
});

it.each([{ swarmId: '..' }, { workerId: 'a/b' }, { swarmId: '%2f' }, { runId: undefined }])(
    '缺失或不合法的运行身份不会发送请求 %o', fields => {
        useAnomalyStore.setState({ activeAnomalies: [{ ...event, ...fields }] });
        render(<AnomalyAlertPanel />);
        expect(abort()).toBeDisabled();
        fireEvent.click(abort());
        expect(post).not.toHaveBeenCalled();
    },
);

it('无会话时不使用默认值，其他会话和无归属告警不可操作', () => {
    useSessionStore.setState({ sessionId: null });
    render(<AnomalyAlertPanel />);
    expect(screen.getByText(/请先选择会话/)).toBeInTheDocument();
    act(() => useSessionStore.setState({ sessionId: 'other' }));
    expect(screen.getByText('当前会话暂无告警')).toBeInTheDocument();
    act(() => useAnomalyStore.setState({ activeAnomalies: [{ ...event, sessionId: undefined }] }));
    expect(screen.queryByRole('button')).not.toBeInTheDocument();
    expect(post).not.toHaveBeenCalled();
});

it('切换会话后旧回执不能处置相同编号的新告警', async () => {
    let finish!: (value: Response) => void;
    post.mockImplementationOnce(() => new Promise(resolve => { finish = resolve; }));
    render(<AnomalyAlertPanel />);
    fireEvent.click(abort());
    const next = { ...event, sessionId: 'session-2', message: '新会话的告警' };
    act(() => {
        useSessionStore.setState({ sessionId: next.sessionId });
        useAnomalyStore.setState({ activeAnomalies: [next] });
    });
    expect(post.mock.calls[0][1]?.signal?.aborted).toBe(true);
    await act(async () => { finish(Response.json(accepted)); });
    expect(screen.getByText(next.message)).toBeInTheDocument();
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
    expect(state().resolvedHistory).toHaveLength(0);
});

it('同一会话更新运行后，旧回执不得消除新告警', async () => {
    post.mockResolvedValueOnce(Response.json(accepted));
    render(<AnomalyAlertPanel />);
    fireEvent.click(abort());
    const next = { ...event, runId: 'run-2' };
    act(() => useAnomalyStore.setState({ activeAnomalies: [next] }));
    await waitFor(() => expect(abort()).toBeEnabled());
    expect(state().activeAnomalies).toEqual([next]);
    expect(state().resolvedHistory).toHaveLength(0);
});
