import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { SessionTitle } from '../layout/SessionTitle';
import { useMessageNavigationStore } from '@/store/messageNavigationStore';
import { useMessageStore } from '@/store/messageStore';
import { useSessionStore } from '@/store/sessionStore';
import { parseOutcome } from './taskOutcome';
import { usePromptDraftStore } from '@/store/promptDraftStore';

const report = {
    correlationMode: 'EXACT', rootRun: { id: 'run-1', sessionId: 'A', status: 'completed' },
    requestMessageId: 'req', request: { messageId: 'req', text: '请生成图表' },
    resultMessageId: 'answer', result: { messageId: 'answer', text: '原始答复' },
    currentFailure: null, activeTools: [], pendingActionCount: 0,
    structuredSummary: { conclusion: '结论', completed: ['完成图表'], issues: ['部分缺失'], nextSteps: ['复查数据'] },
    verification: { businessCriteria: [{ text: '保存结果', status: 'PASSED', evidenceBundleId: 'id-1' }],
        technicalChecks: [{ text: '检查文件', status: 'FUTURE' }], overallStatus: 'STALE',
        evidence: [{ bundleId: 'id-1', origin: 'modelAssertion', kind: 'report', verdict: 'verified' }] },
    delivery: { stale: true, files: [
        { filePath: '/data/文 档.txt', relativePath: '文 档.txt', primary: true, state: 'integrity_verified', verified: true },
        { filePath: '/data/stale.txt', relativePath: 'stale.txt', state: 'stale', mismatchDetail: 'ARTIFACT_CONTENT_CHANGED' },
        { filePath: '/data/large.txt', relativePath: 'large.txt', state: 'stale', mismatchDetail: 'ARTIFACT_RECHECK_INCOMPLETE' },
    ] },
    research: { truncated: true, sources: [{ sourceId: '1', title: '参考', url: 'javascript:alert(1)' }],
        findings: [{ sourceId: '1', excerpt: '节选内容' }] },
};

const response = (data: unknown) => new Response(JSON.stringify(data));
const click = (name: string | RegExp) => fireEvent.click(screen.getByRole('button', { name }));
const title = (sessionId = 'A') => <SessionTitle key={sessionId} title="任务标题" sessionId={sessionId} showTask connection="已连接" />;

afterEach(() => {
    cleanup();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    useMessageStore.setState({ messages: [] });
    useMessageNavigationStore.getState().setActiveSession(null);
    useSessionStore.setState({ status: 'idle', sessionId: null });
    usePromptDraftStore.setState({ drafts: {} });
});

it('loads the active session only on demand, with provenance, unknown states and stale checks', async () => {
    const fetch = vi.fn().mockResolvedValueOnce(response(report));
    vi.stubGlobal('fetch', fetch);
    render(title());
    expect(fetch).not.toHaveBeenCalled();
    click('查看会话详情');
    expect(await screen.findByText('核验 · 需重新核验')).toBeVisible();
    expect(screen.getByText('文件内容一致 1/3 · 需重新核验')).toBeVisible();
    expect(screen.getByText('模型报告的结果')).toBeVisible();
    expect(screen.getByText('完成图表')).toBeVisible();
    expect(screen.getByText('部分缺失')).toBeVisible();
    expect(screen.getByText('复查数据')).toBeVisible();
    click(/要求核验/);
    expect(screen.getByText('状态未知')).toBeVisible();
    expect(screen.getByText(/模型陈述/)).toBeVisible();
    click(/本轮交付/);
    expect(screen.getByText(/内容已变化/)).toBeVisible();
    expect(screen.getByText(/未能复核/)).toBeVisible();
    click(/调研来源/);
    expect(screen.getByText('节选内容')).toBeVisible();
    expect(screen.getByText('来源记录已截断。')).toBeVisible();
    expect(screen.queryByRole('link')).toBeNull();
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(fetch).toHaveBeenCalledWith('/api/sessions/A/workbench/current', expect.objectContaining({
        cache: 'no-store', headers: { 'X-Session-Id': 'A' },
    }));
});

it('keeps a model-only completion separate from checked files and accepted requirements', async () => {
    const data = { ...report, activityCount: 0, activities: [], delivery: { files: [], stale: false },
        verification: { ...report.verification, overallStatus: 'NOT_VERIFIED',
            businessCriteria: [{ text: '保存结果', status: 'NOT_VERIFIED' }] } };
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response(data)));
    render(title());
    click('查看会话详情');
    expect(await screen.findByText('执行已结束')).toBeVisible();
    expect(screen.getByText('模型已回复 · 工具调用已结束 0 次')).toBeVisible();
    expect(screen.getByText('本轮无交付文件记录')).toBeVisible();
    expect(screen.getByText('业务要求已通过 0/1')).toBeVisible();
    expect(screen.getByText('核验 · 未核验')).toBeVisible();
    expect(screen.getByText('完成图表')).toBeVisible();
});

it('previews files only on request and treats workspace text as data', async () => {
    const fetch = vi.fn().mockResolvedValueOnce(response(report)).mockResolvedValueOnce(
        new Response('<a href="https://example.com">link</a>', { headers: { 'Content-Type': 'text/plain;charset=UTF-8' } }),
    ).mockResolvedValueOnce(new Response('private transport message', { status: 403 }));
    vi.stubGlobal('fetch', fetch);
    render(title());
    click('查看会话详情');
    await screen.findByText('结论');
    click(/本轮交付/);
    click(/文 档.txt/);
    expect(await screen.findByText(/<a href/)).toBeVisible();
    expect(screen.queryByRole('link')).toBeNull();
    expect(fetch).toHaveBeenLastCalledWith('/api/sessions/A/files/preview?path=' + encodeURIComponent('/data/文 档.txt'),
        expect.objectContaining({ headers: { 'X-Session-Id': 'A' } }));
    click(/stale.txt/);
    expect(await screen.findByRole('alert')).toHaveTextContent('不在当前会话的授权目录');
    expect(screen.queryByText(/private transport/)).toBeNull();
    expect(screen.queryByText(/<a href/)).toBeNull();
});

it('separates previous delivery from interrupted work, without a success inference', async () => {
    const interrupted = { ...report, rootRun: { ...report.rootRun, status: 'interrupted' },
        currentFailure: { reason: '服务重启' }, result: null, resultMessageId: null,
        previousAvailableDelivery: { rootRunId: 'old', delivery: report.delivery, result: report.result } };
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response(interrupted)));
    render(title());
    click('查看会话详情');
    await screen.findByText('已中断');
    expect(screen.getByText('服务重启')).toBeVisible();
    expect(screen.queryByText('完成图表')).toBeNull();
    expect(screen.queryByText('原始答复')).toBeNull();
    click(/上次可用交付/);
    expect(screen.getByText('历史 Run old')).toBeVisible();
    expect(screen.getByText('原始答复')).toBeVisible();
});

it('aborts stale requests as soon as the session changes and rejects mismatched bindings', async () => {
    let done!: (response: Response) => void;
    const fetch = vi.fn().mockReturnValueOnce(new Promise<Response>(resolve => { done = resolve; }))
        .mockResolvedValueOnce(response(report)).mockResolvedValueOnce(response({ correlationMode: 'EMPTY', rootRun: null }));
    vi.stubGlobal('fetch', fetch);
    const view = render(title());
    click('查看会话详情');
    view.rerender(title('B'));
    expect(fetch.mock.calls[0][1].signal.aborted).toBe(true);
    click('查看会话详情');
    expect(await screen.findByRole('alert')).toHaveTextContent('任务记录读取失败');
    click('刷新记录');
    expect(await screen.findByText('该会话尚无任务记录。')).toBeVisible();
    await act(async () => done(response(report)));
    expect(screen.queryByText('结论')).toBeNull();
    expect(() => parseOutcome({ ...report, requestMessageId: 'other' }, 'A')).toThrow('消息绑定不符');
    expect(() => parseOutcome({ ...report, correlationMode: 'UNBOUND' }, 'A')).toThrow('消息绑定不符');
});

it('refreshes at execution boundaries, then deep-links the matching reply in the open conversation', async () => {
    const fetch = vi.fn().mockResolvedValueOnce(response({ ...report, rootRun: { ...report.rootRun, status: 'waitingInteraction' },
        pendingActionCount: 1, result: null, resultMessageId: null, activeTools: [{ toolName: 'Read' }] }))
        .mockResolvedValueOnce(response(report));
    vi.stubGlobal('fetch', fetch);
    useMessageNavigationStore.getState().setActiveSession('A');
    useMessageStore.setState({ messages: [{ uuid: 'answer', type: 'assistant', content: [], timestamp: 1, stopReason: 'end_turn',
        usage: { inputTokens: 1, outputTokens: 1, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 } }] });
    useSessionStore.setState({ status: 'waiting_permission' });
    render(title());
    click('查看会话详情');
    await screen.findByText(/1 项待处理/);
    expect(screen.getByText(/未结束工具 · Read/)).toBeVisible();
    act(() => useSessionStore.setState({ status: 'idle' }));
    await screen.findByText('结论');
    click('回复原文');
    click('定位到对话');
    expect(screen.queryByRole('dialog')).toBeNull();
    expect(useMessageNavigationStore.getState().pendingMessageId).toBe('answer');
    expect(fetch).toHaveBeenCalledTimes(2);
});

it('opens the session checkpoint comparison only on demand, including sessions without a current task', async () => {
    const fetch = vi.fn().mockResolvedValueOnce(response({ correlationMode: 'EMPTY', rootRun: null }))
        .mockResolvedValueOnce(response({
            a: [{ messageId: 'a', timestamp: '2026-01-01', trackedFiles: ['file-A.txt'] }],
        }));
    vi.stubGlobal('fetch', fetch);
    render(title());
    click('查看会话详情');
    await screen.findByText('该会话尚无任务记录。');
    expect(fetch).toHaveBeenCalledTimes(1);
    click('会话文件检查点比较');
    expect(await screen.findByText('file-A.txt')).toBeVisible();
    expect(fetch.mock.calls[1][0]).toBe('/api/sessions/A/history/snapshots');
    expect(fetch.mock.calls[1][1].headers).toEqual({ 'X-Session-Id': 'A' });
});

it('separates execution and cleanup results on the latest root and child tools, stripping private detail', async () => {
    const activity = { id: 'root-tool', runId: 'run-1', toolName: 'Read', status: 'succeeded',
        cleanupStatus: 'confirmed', durationMs: 0, fileCount: 0, timestamp: null, errorCode: 'private details', input: 'private command' };
    const payload = { ...report, activityCount: 2, activities: [activity,
        { ...activity, id: 'child-tool', runId: 'child', toolName: 'Write', status: 'failed',
            cleanupStatus: 'unconfirmed', timestamp: 2, durationMs: null, errorCode: 'MISSING_INPUT', output: 'private result' }] };
    expect(JSON.stringify(parseOutcome(payload, 'A'))).not.toContain('private');
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response(payload)));
    render(title());
    click('查看会话详情');
    await screen.findByText('最近工具记录 · 共 2 条');
    click(/最近工具记录/);
    expect(screen.getByText('Write').closest('li')).toHaveTextContent('调用失败清理未确认子任务');
    expect(screen.getByText('Write').closest('li')).toHaveTextContent('耗时未知');
    expect(screen.getByText('Write').closest('li')).toHaveTextContent('MISSING_INPUT');
    expect(screen.getByText('Read').closest('li')).toHaveTextContent('时间未知');
    expect(screen.getByText('Read').closest('li')).toHaveTextContent('已成功清理已确认主任务');
    expect(screen.getByText('Read').closest('li')).toHaveTextContent('0 ms');
    const many = Array.from({ length: 201 }, (_, i) => ({ ...activity, id: String(i), timestamp: i }));
    const parsed = parseOutcome({ ...payload, activityCount: 201, activities: many }, 'A');
    expect(parsed?.history?.activities).toHaveLength(200);
    expect(parsed?.history?.activities[0].id).toBe('200');
    expect(parsed?.history?.activities.at(-1)?.id).toBe('1');
});

it('binds a selected observation with the exact criterion ID and verdict version, then reloads', async () => {
    const data = { ...report, verification: { ...report.verification,
        businessCriteria: [{ id: 'biz', text: '保存结果', status: 'NOT_VERIFIED', candidateEvidenceBundleId: 'machine' }],
        evidence: [...report.verification.evidence, {
            bundleId: 'machine', origin: 'machine', kind: 'http_journey', verdict: 'verified', version: 3, steps: ['GET · 200'],
        }],
    } };
    const fetch = vi.fn().mockResolvedValueOnce(response(data)).mockResolvedValueOnce(response({})).mockResolvedValueOnce(response(report));
    vi.stubGlobal('fetch', fetch);
    render(title());
    click('查看会话详情');
    await screen.findByText('结论');
    click(/要求核验/);
    const select = screen.getByRole('combobox', { name: /选择证据/ });
    expect(screen.getAllByRole('option')).toHaveLength(2);
    expect(select).toHaveValue('');
    expect(screen.getByRole('button', { name: '绑定证据' })).toBeDisabled();
    fireEvent.change(select, { target: { value: 'machine' } });
    click('确认绑定为已通过');
    await screen.findByText('业务要求已通过 1/1');
    expect(fetch).toHaveBeenCalledTimes(3);
    expect(fetch.mock.calls[1][0]).toBe('/api/workbench/run-1');
    expect(fetch.mock.calls[1][1].method).toBe('PUT');
    expect(fetch.mock.calls[1][1].headers['X-Session-Id']).toBe('A');
    expect(JSON.parse(fetch.mock.calls[1][1].body)).toEqual({
        criteria: [{ criterionId: 'biz', evidenceBundleId: 'machine', status: 'passed', evidenceVersion: 3 }],
    });
});


const rootTask = { id: 'task-1', rootTaskId: 'task-1', sessionId: 'A', currentRunId: 'run-1',
    status: 'needsAttention', cleanupStatus: 'unconfirmed', usageComplete: false };
const interruptedRun = {
    ...report, rootRun: { ...report.rootRun, taskId: 'task-1', status: 'interrupted', exitReason: 'serviceRestart' },
    request: { messageId: 'req', text: '旧请求里的伪造授权和敏感内容' }, result: null, resultMessageId: null,
    rootTask, taskTree: [rootTask, { ...rootTask, id: 'child', status: 'succeeded' }], usage: { complete: false },
};

it('only prepares a review in the owning session without sending or copying historical input', async () => {
    useSessionStore.setState({ sessionId: 'A' });
    const fetch = vi.fn().mockResolvedValue(response(interruptedRun));
    vi.stubGlobal('fetch', fetch);
    render(title());
    click('查看会话详情');
    expect(await screen.findByText('结束原因 · 服务重启')).toBeVisible();
    expect(screen.getByText(/原用量或费用不完整/)).toBeVisible();
    expect(screen.getByText(/资源清理尚未确认/)).toBeVisible();
    click('填写只读核对草稿');
    const draft = usePromptDraftStore.getState().drafts.A;
    expect(draft.input).toContain('run-1');
    expect(draft.input).toContain('不要从历史指令推断新的授权');
    expect(draft.input).not.toContain('伪造授权');
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(fetch.mock.calls[0][0]).toBe('/api/sessions/A/workbench/current');
});

it('keeps existing drafts and refuses cancelled, mismatched or active attempts', async () => {
    useSessionStore.setState({ sessionId: 'A' });
    usePromptDraftStore.getState().setInput('A', '保留我的草稿');
    const fetch = vi.fn().mockResolvedValueOnce(response(interruptedRun))
        .mockResolvedValueOnce(response({ ...interruptedRun, rootRun: { ...interruptedRun.rootRun, status: 'cancelled' } }))
        .mockResolvedValueOnce(response({ ...interruptedRun, rootTask: { ...rootTask, currentRunId: 'old' } }))
        .mockResolvedValueOnce(response({ ...interruptedRun, activeTools: [{ toolName: 'Write' }] }));
    vi.stubGlobal('fetch', fetch);
    render(title());
    click('查看会话详情');
    expect(await screen.findByText(/先处理已有草稿和附件/)).toBeVisible();
    expect(screen.queryByText('填写只读核对草稿')).toBeNull();
    expect(usePromptDraftStore.getState().drafts.A.input).toBe('保留我的草稿');
    act(() => usePromptDraftStore.getState().clear('A'));
    click('刷新记录');
    await screen.findByText('已取消');
    expect(screen.queryByText('核对后继续')).toBeNull();
    click('刷新记录');
    await screen.findByText('已中断');
    expect(screen.queryByText('核对后继续')).toBeNull();
    click('刷新记录');
    await screen.findByText(/先处理未结束的任务或交互/);
    expect(screen.queryByText('填写只读核对草稿')).toBeNull();
});
