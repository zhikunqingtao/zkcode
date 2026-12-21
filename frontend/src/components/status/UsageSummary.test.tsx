import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { useCostStore } from '@/store/costStore';
import { useMessageStore } from '@/store/messageStore';
import { useSessionStore } from '@/store/sessionStore';
import { useModelStore } from '@/store/modelStore';
import { bindSessionAndWait, dispatch, resetBoundSession } from '@/api/dispatch';
import { runtimeEnvelope } from '@/test/runtimeEnvelope';
import { Header } from '@/components/layout/Header';
import { UsageSummary } from './UsageSummary';

const turn = {
    totalTokens: 200, inputTokens: 180, outputTokens: 20, cacheReadTokens: 30,
    estimatedCostCny: 0.003, ledgerCostUsd: 0.000_001_009, usageComplete: true, pendingCalls: 0,
};
const snapshot = {
    turn, session: { ...turn, totalTokens: 10200, inputTokens: 10180, estimatedCostCny: null, ledgerCostUsd: 1.25 },
    runId: 'r', active: false, outputTps: 15.5,
    context: { inputTokens: 999999, maxTokens: 1000000 },
};
const response = (body: unknown) => ({ ok: true, json: async () => body });

beforeEach(() => {
    useMessageStore.getState().clearMessages();
    useSessionStore.setState({ status: 'idle', sessionId: 'chat', purpose: 'chat' });
    useModelStore.setState({ loaded: true, models: [] });
});
afterEach(() => {
    resetBoundSession();
    vi.unstubAllGlobals();
});

it('shows weighted speed, inclusive tokens, independent CNY completeness and the latest window', async () => {
    const request = vi.fn().mockResolvedValue(response(snapshot));
    vi.stubGlobal('fetch', request);
    render(<UsageSummary sessionId="chat" />);
    expect(await screen.findByText('15.5 tok/s')).toBeInTheDocument();
    expect(screen.getByText('本轮').parentElement).toHaveTextContent('200 tok<¥0.01');
    expect(screen.getByText('会话').parentElement).toHaveTextContent('10.2K tok—');
    expect(screen.getByText('16.7%')).toBeInTheDocument();
    expect(screen.getByText('>99.9%')).toBeInTheDocument();
    expect(request).toHaveBeenCalledWith('/api/runs/session/chat/usage', expect.objectContaining({
        headers: { 'X-Session-Id': 'chat' }, cache: 'no-store',
    }));
    act(() => useSessionStore.getState().setStatus('streaming'));
    expect(screen.queryByText('15.5 tok/s')).toBeNull();
    expect(screen.queryByText('>99.9%')).toBeNull();
    expect(screen.getByText('本轮').parentElement).not.toHaveTextContent('¥');
    expect(screen.getByText('会话').parentElement).toHaveTextContent('10.2K tok');
});

it('refreshes on settlement, distinguishes missing and zero cache, and ignores token deltas', async () => {
    const request = vi.fn().mockResolvedValue(response({ ...snapshot, active: true,
        turn: { ...turn, cacheReadTokens: null, usageComplete: false }, context: null, outputTps: null }));
    vi.stubGlobal('fetch', request);
    useSessionStore.setState({ status: 'streaming' });
    render(<UsageSummary sessionId="chat" />);
    expect(await screen.findByText('≥200 tok')).toBeInTheDocument();
    expect(screen.getByTitle('本轮暂无完整缓存数据')).toBeInTheDocument();
    expect(screen.queryByText('0%')).toBeNull();
    expect(screen.queryByText('<¥0.01')).toBeNull();
    request.mockResolvedValue(response({ ...snapshot, active: true, turn: { ...turn, cacheReadTokens: 0 },
        context: { inputTokens: 1, maxTokens: 1000000 } }));
    act(() => useCostStore.getState().updateCost({ sessionCost: 0, totalCost: 0, usage: {
        inputTokens: 180, outputTokens: 20, cacheReadInputTokens: 0, cacheCreationInputTokens: 0,
    } }));
    expect(await screen.findByText('0%')).toBeInTheDocument();
    expect(screen.getByText('<0.1%')).toBeInTheDocument();
    act(() => useMessageStore.getState().appendStreamDelta('text', 'run:r', true));
    await waitFor(() => expect(request).toHaveBeenCalledTimes(3));
    act(() => useMessageStore.getState().appendStreamDelta('more', 'run:r', true));
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 90)); });
    expect(request).toHaveBeenCalledTimes(3);
});

it('re-reads the ledger on terminal cost updates even when the last request usage is unchanged', async () => {
    const settled = { sessionCost: 0, totalCost: 0, usageComplete: false };
    useCostStore.getState().updateCost(settled);
    const lastRequest = useCostStore.getState().usage;
    const request = vi.fn()
        .mockResolvedValueOnce(response({ ...snapshot, active: true, turn: { ...turn, pendingCalls: 1 } }))
        .mockResolvedValueOnce(response({ ...snapshot, turn: { ...turn, usageComplete: false } }));
    vi.stubGlobal('fetch', request);
    render(<UsageSummary sessionId="chat" />);
    expect(await screen.findByText('≥200 tok')).toBeInTheDocument();
    expect(screen.getByText('<¥0.01')).toBeInTheDocument();
    // A provider error already returned the UI to idle. commit_run follows
    // with a cost_update without usage and may repeat the same coverage flags.
    act(() => dispatch({ ...runtimeEnvelope(), type: 'cost_update', ...settled }));
    await waitFor(() => expect(request).toHaveBeenCalledTimes(2));
    expect(useCostStore.getState().usage).toBe(lastRequest);
    expect(screen.queryByText('<¥0.01')).toBeNull();
    expect(screen.getByTitle('本轮暂无完整缓存数据')).toBeInTheDocument();
});

it('does not attribute the previous active snapshot to a new instruction or a different stream', async () => {
    const active = { ...snapshot, active: true };
    const request = vi.fn().mockResolvedValue(response(active));
    vi.stubGlobal('fetch', request);
    render(<UsageSummary sessionId="chat" />);
    await screen.findByText('15.5 tok/s');
    act(() => {
        useSessionStore.getState().setStatus('streaming');
        useMessageStore.getState().addMessage({
            type: 'user', uuid: 'q2', timestamp: 10, content: [{ type: 'text', text: 'next' }],
        });
    });
    expect(screen.queryByText('15.5 tok/s')).toBeNull();
    expect(screen.getByText('10.2K tok')).toBeInTheDocument();
    act(() => useMessageStore.getState().addMessage({
        type: 'system', subtype: 'task_boundary', uuid: 'b2', timestamp: 11, content: '', metadata: { runId: 'r2' },
    }));
    await waitFor(() => expect(request).toHaveBeenCalledTimes(2));
    expect(screen.queryByText('15.5 tok/s')).toBeNull();
    act(() => useMessageStore.getState().appendStreamDelta('text', 'sourceRun:r2', true));
    await waitFor(() => expect(request).toHaveBeenCalledTimes(3));
    expect(screen.queryByText('200 tok')).toBeNull();
    request.mockResolvedValue(response({ ...active, runId: 'r2', outputTps: 42 }));
    act(() => useCostStore.getState().updateCost({ sessionCost: 0, totalCost: 0 }));
    await screen.findByText('42 tok/s');
    act(() => useMessageStore.getState().addMessage({
        type: 'user', uuid: 'steer', timestamp: 12, content: [{ type: 'text', text: 'keep going' }],
        meta: { steering: true },
    }));
    expect(screen.getByText('42 tok/s')).toBeInTheDocument();
});

it('matches broadcast boundaries when another client starts a run and restores its latest usage', async () => {
    const sessionId = 'chat';
    const request = vi.fn().mockResolvedValue(response(snapshot));
    vi.stubGlobal('fetch', request);
    const restore = () => bindSessionAndWait(sessionId, ({ bindRequestId, bindingEpoch }) => {
        dispatch({
            ...runtimeEnvelope(), type: 'session_restored', protocolVersion: 4, bindRequestId, bindingEpoch,
            metadata: { sessionId, model: 'model', permissionMode: 'DEFAULT', status: 'idle' },
            messages: [{ type: 'user', uuid: 'q', timestamp: 1, content: [{ type: 'text', text: 'task' }] }],
        });
    });
    await expect(restore()).resolves.toBe(true);
    render(<Header />);
    await screen.findByText('15.5 tok/s');
    const context = { sessionId, taskId: 'r2', runId: 'r2', sourceRunId: 'r2', sourceTaskId: 'r2' };
    act(() => dispatch({ ...runtimeEnvelope(context), type: 'task_boundary', messageId: 'b2', taskId: 'r2' }));
    expect(screen.queryByText('15.5 tok/s')).toBeNull();
    act(() => dispatch({ ...runtimeEnvelope(context), type: 'stream_delta', messageId: 'a2', delta: 'text' }));
    expect(screen.queryByText('15.5 tok/s')).toBeNull();
    request.mockResolvedValue(response({ ...snapshot, runId: 'r2', outputTps: 25 }));
    await act(async () => { await restore(); });
    await screen.findByText('25 tok/s');
    request.mockResolvedValue(response({ ...snapshot, runId: 'r2', outputTps: 26 }));
    await act(async () => { await restore(); });
    await screen.findByText('26 tok/s');
});

it('distinguishes an unavailable ledger from an empty one and retries without sending a chat', async () => {
    const request = vi.fn()
        .mockResolvedValueOnce({ ok: false })
        .mockResolvedValueOnce(response(snapshot))
        .mockResolvedValueOnce(response({ groups: [] }));
    vi.stubGlobal('fetch', request);
    render(<UsageSummary sessionId="chat" />);
    fireEvent.click(screen.getByRole('button', { name: '查看模型用量详情' }));
    const retry = await screen.findByRole('button', { name: '重试读取用量' });
    expect(screen.queryByText('尚无已报告用量')).toBeNull();
    fireEvent.click(retry);
    expect(await screen.findByText('15.5 tok/s')).toBeInTheDocument();
    expect(await screen.findByText('尚无模型调用')).toBeInTheDocument();
    expect(request.mock.calls.map(([url]) => url)).toEqual([
        '/api/runs/session/chat/usage', '/api/runs/session/chat/usage', '/api/usage/summary?groupBy=model',
    ]);
});

it('does not fetch on the home screen or accept a late response after changing sessions', async () => {
    let resolve!: (value: unknown) => void;
    const first = new Promise(res => { resolve = res; });
    const request = vi.fn().mockReturnValueOnce(first).mockResolvedValue(response({ ...snapshot, outputTps: 42 }));
    vi.stubGlobal('fetch', request);
    render(<Header />);
    expect(screen.queryByRole('group', { name: '模型用量' })).toBeNull();
    act(() => useMessageStore.getState().addMessage({ type: 'user', content: [], uuid: 'q', timestamp: 1 }));
    await waitFor(() => expect(request).toHaveBeenCalledTimes(1));
    act(() => useSessionStore.setState({ sessionId: 'other' }));
    expect(await screen.findByText('42 tok/s')).toBeInTheDocument();
    await act(async () => resolve(response(snapshot)));
    expect(screen.queryByText('15.5 tok/s')).toBeNull();
    expect(request.mock.calls[0][1].signal.aborted).toBe(true);
});

it('opens the scoped breakdown and keeps unpriced groups unknown', async () => {
    const request = vi.fn().mockResolvedValueOnce(response(snapshot)).mockResolvedValue(response({
        groups: [{ key: 'custom', runs: 1, totalTokens: 101, totalCostCny: 0, unpricedRuns: 1 }],
    }));
    vi.stubGlobal('fetch', request);
    render(<UsageSummary sessionId="chat" />);
    await screen.findByText('15.5 tok/s');
    fireEvent.click(screen.getByRole('button', { name: '查看模型用量详情' }));
    expect(await screen.findByText('custom')).toBeInTheDocument();
    expect(screen.getByText('未知')).toBeInTheDocument();
    expect(screen.getByTitle('本轮成本')).toHaveTextContent('$0.000001009');
    expect(screen.getByTitle('当前会话成本')).toHaveTextContent('$1.250');
    expect(screen.getByText(/人民币预估费用.*¥0\.003/)).toBeInTheDocument();
    expect(screen.getByText(/人民币预估费用.*费用未知/)).toBeInTheDocument();
    fireEvent.change(screen.getByRole('combobox', { name: '用量分组' }), { target: { value: 'agent_type' } });
    await waitFor(() => expect(request).toHaveBeenLastCalledWith('/api/usage/summary?groupBy=agent_type',
        expect.objectContaining({ headers: { 'X-Session-Id': 'chat' } })));
    request.mockResolvedValueOnce(response({ ...snapshot, session: { ...snapshot.session, totalTokens: 10201 } })).mockResolvedValueOnce(response({
        groups: [{ key: 'agent', runs: 2, totalTokens: 201, totalCostCny: 1, unpricedRuns: 0 }],
    }));
    act(() => useCostStore.getState().updateCost({ sessionCost: 0, totalCost: 0, usage: {
        inputTokens: 181, outputTokens: 20, cacheReadInputTokens: 0, cacheCreationInputTokens: 0,
    } }));
    expect(await screen.findByText('agent')).toBeInTheDocument();
    expect(screen.getByText('≈¥1.00')).toBeInTheDocument();
    expect(screen.getByRole('combobox', { name: '用量分组' })).toHaveValue('agent_type');
});

it('keeps missing USD charges unknown even if the live process reports a numeric total', async () => {
    useCostStore.setState({ sessionCost: 3, totalCost: 5, sessionPricingStatus: 'known', totalPricingStatus: 'known' });
    useMessageStore.getState().addMessage({ type: 'user', content: [], uuid: 'q', timestamp: 1 });
    const request = vi.fn().mockResolvedValueOnce(response({
        ...snapshot, session: { ...snapshot.session, ledgerCostUsd: null },
    })).mockResolvedValue(response({ groups: [] }));
    vi.stubGlobal('fetch', request);
    render(<Header />);
    await screen.findByText('15.5 tok/s');
    fireEvent.click(screen.getByRole('button', { name: '查看模型用量详情' }));
    await screen.findByText('尚无模型调用');
    expect(screen.getByTitle(/当前会话成本.*费用未知/)).toHaveTextContent('费用未知');
    expect(screen.getByTitle('本轮成本')).toHaveTextContent('$0.000001009');
    expect(screen.queryByText('$3.000')).toBeNull();
    expect(screen.queryByTitle(/全局累计/)).toBeNull();
});
