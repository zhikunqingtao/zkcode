import { useEffect, useState } from 'react';
import { Gauge } from 'lucide-react';
import { Dialog } from '@/components/ui/Dialog';
import { useCostStore } from '@/store/costStore';
import { belongsToRun, useMessageStore, type MessageStoreState } from '@/store/messageStore';
import { isInstructionalUserMessage } from '@/store/selectors/turnProjection';
import { useSessionStore } from '@/store/sessionStore';

interface Totals {
    inputTokens: number;
    outputTokens: number;
    totalTokens: number;
    cacheReadTokens: number | null;
    estimatedCostCny: number | null;
    ledgerCostUsd: number | null;
    usageComplete: boolean;
    pendingCalls: number;
}

interface Snapshot {
    runId: string | null;
    active: boolean;
    turn: Totals;
    session: Totals;
    outputTps: number | null;
    context: { inputTokens: number; maxTokens: number } | null;
}

interface UsageGroup {
    key: string;
    runs: number;
    totalTokens: number;
    totalCostCny: number;
    unpricedRuns: number;
}

const compact = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 });
const percent = new Intl.NumberFormat('en-US', { style: 'percent', maximumFractionDigits: 1 });
const exactCny = new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 8 });
const ledgerUsd = new Intl.NumberFormat('en-US', {
    style: 'currency', currency: 'USD', minimumFractionDigits: 3, maximumFractionDigits: 9,
});

function share(value: number | null | undefined, total: number | undefined) {
    if (value == null || !Number.isFinite(value) || value < 0 || !total || total <= 0) return '—';
    const ratio = Math.min(1, value / total);
    if (ratio > 0 && ratio < 0.001) return '<0.1%';
    if (ratio > 0.999 && ratio < 1) return '>99.9%';
    return percent.format(ratio);
}

function estimate(cost: number | null | undefined) {
    if (cost == null || !Number.isFinite(cost) || cost < 0) return '—';
    if (cost > 0 && cost < 0.01) return '<¥0.01';
    return `≈¥${cost >= 1000 ? compact.format(cost) : cost.toFixed(2)}`;
}

async function load<T>(url: string, sessionId: string, signal: AbortSignal): Promise<T> {
    const response = await fetch(url, { headers: { 'X-Session-Id': sessionId }, signal, cache: 'no-store' });
    if (!response.ok) throw new Error('用量暂不可用');
    return response.json();
}

// A local submission precedes its durable run. A second client, on the other
// hand, may receive a boundary and stream without ever submitting locally.
function matchesTurn({ messages, conversationPartitionKey }: MessageStoreState, snapshot: Snapshot | null, busy: boolean) {
    if (!snapshot?.runId || (busy && !snapshot.active)) return false;
    const last = messages.at(-1);
    if (last?.type === 'system' && last.subtype === 'task_boundary' && last.metadata?.runId) {
        return last.metadata.runId === snapshot.runId;
    }
    if (conversationPartitionKey.startsWith('sourceRun:') || conversationPartitionKey.startsWith('run:')) {
        return belongsToRun(conversationPartitionKey, snapshot.runId);
    }
    return !busy || !last || !isInstructionalUserMessage(last);
}

// Observe durable boundaries, never the text of each token. A reconnect or
// replay replaces the snapshot rather than adding the same usage again.
function useSnapshot(sessionId: string) {
    const status = useSessionStore(s => s.status);
    const revision = useCostStore(s => s.ledgerRevision);
    const messageId = useMessageStore(s => s.messages.at(-1)?.uuid);
    const [refresh, setRefresh] = useState(0);
    const [state, setState] = useState<Snapshot | 'error' | null>(null);
    useEffect(() => {
        const controller = new AbortController();
        const { signal } = controller;
        const timer = window.setTimeout(() => {
            void load<Snapshot>(`/api/runs/session/${encodeURIComponent(sessionId)}/usage`, sessionId, signal)
                .then(next => {
                    if (!signal.aborted) setState(next?.turn && next.session ? next : 'error');
                })
                .catch(() => { if (!signal.aborted) setState('error'); });
        }, 70);
        return () => { clearTimeout(timer); controller.abort(); };
    }, [sessionId, status, revision, messageId, refresh]);
    const snapshot = state === 'error' ? null : state;
    const matches = useMessageStore(s => matchesTurn(s, snapshot, status !== 'idle'));
    const retry = () => {
        setState(null);
        setRefresh(n => n + 1);
    };
    return { current: matches ? snapshot : null, session: snapshot?.session, failed: state === 'error', retry };
}

function UsageRow({ label, totals }: { label: string; totals?: Totals }) {
    const tokens = totals?.totalTokens;
    const cost = totals?.usageComplete ? totals.estimatedCostCny : null;
    const partial = totals && (!totals.usageComplete || totals.pendingCalls > 0);
    const detail = totals && tokens
        ? `${label}输入 ${totals.inputTokens.toLocaleString()}，输出 ${totals.outputTokens.toLocaleString()} tok${partial ? '（仅含已上报部分）' : ''}`
        : '尚无已报告用量';
    return <span className="contents">
        <span className="text-t2">{label}</span>
        <span className="text-right" title={detail}>
            {tokens ? `${partial ? '≥' : ''}${compact.format(tokens)} tok` : '—'}
        </span>
        <span className="text-right" title={cost == null ? `${label}费用未知` : `${label}已上报用量的预估费用 ¥${exactCny.format(cost)}`}>
            {estimate(cost)}
        </span>
    </span>;
}

function UsageDetail({ label, totals }: { label: string; totals?: Totals }) {
    const cost = totals?.usageComplete ? totals.ledgerCostUsd : null;
    const cny = totals?.usageComplete ? totals.estimatedCostCny : null;
    const known = cost != null && Number.isFinite(cost) && cost >= 0;
    const partial = totals && (!totals.usageComplete || totals.pendingCalls > 0);
    const title = label === '会话' ? '当前会话成本' : '本轮成本';
    return <p className="tabular-nums">
        <strong>{label}</strong>　{totals?.totalTokens
            ? `输入 ${totals.inputTokens.toLocaleString()} · 输出 ${totals.outputTokens.toLocaleString()} tok`
            : '尚无已报告用量'}
        {partial && '（仅统计已报告部分）'}
        <span className="block text-xs text-t2">
            人民币预估费用　{cny == null ? '费用未知' : `¥${exactCny.format(cny)}`}
        </span>
        <span className="block text-xs text-t2" title={known ? title : `${title} · 费用未知`}>
            美元参考费用　{known ? ledgerUsd.format(cost) : '费用未知'}
        </span>
    </p>;
}

function Breakdown({ sessionId, totals }: { sessionId: string; totals?: Totals }) {
    const [groupBy, setGroupBy] = useState<'model' | 'agent_type'>('model');
    const [groups, setGroups] = useState<UsageGroup[] | 'error' | null>(null);
    useEffect(() => {
        const controller = new AbortController();
        const { signal } = controller;
        setGroups(null);
        void load<{groups: UsageGroup[]}>(`/api/usage/summary?groupBy=${groupBy}`, sessionId, signal)
            .then(data => { if (!signal.aborted) setGroups(Array.isArray(data.groups) ? data.groups : 'error'); })
            .catch(() => { if (!signal.aborted) setGroups('error'); });
        return () => controller.abort();
    }, [sessionId, groupBy, totals]);

    return <section className="border-t border-hairline pt-3">
        <div className="flex items-center justify-between gap-2 pb-2">
            <h3 className="font-medium">本会话近 30 天（UTC）</h3>
            <select aria-label="用量分组" className="rounded-lg border border-hairline bg-surface2 px-2 py-1.5"
                value={groupBy} onChange={e => setGroupBy(e.target.value === 'agent_type' ? 'agent_type' : 'model')}>
                <option value="model">按模型</option><option value="agent_type">按代理类型</option>
            </select>
        </div>
        {!Array.isArray(groups) || groups.length === 0
            ? <p className="text-t2">{groups === null ? '正在读取…' : groups === 'error' ? '汇总暂不可用' : '尚无模型调用'}</p>
            : <table className="w-full table-fixed text-right text-xs tabular-nums">
                <thead className="text-t2"><tr><th className="w-[45%] text-left">{groupBy === 'model' ? '模型' : '代理类型'}</th><th>运行数</th><th>Token</th><th>预估费用</th></tr></thead>
                <tbody>{groups.map(row => <tr key={row.key} className="border-t border-hairline">
                    <td className="break-all py-2 text-left">{row.key}</td><td>{row.runs}</td>
                    <td title={row.totalTokens.toLocaleString()}>{compact.format(row.totalTokens)}</td>
                    <td title={row.unpricedRuns ? `${row.unpricedRuns} 次运行缺少完整价格` : undefined}>
                        {row.unpricedRuns ? '未知' : estimate(row.totalCostCny)}
                    </td>
                </tr>)}</tbody>
            </table>}
    </section>;
}

/** Only mount for a bound chat. The caller keys this by session to isolate late replies. */
export function UsageSummary({ sessionId }: { sessionId: string }) {
    const [open, setOpen] = useState(false);
    const { current, session, failed, retry } = useSnapshot(sessionId);
    const speed = current?.outputTps;
    const context = current?.context;
    const turn = current?.turn;
    const hit = share(turn?.usageComplete ? turn.cacheReadTokens : null, turn?.inputTokens);
    const contextTitle = context
        ? `最近一次成功请求上报的输入量 / 当次模型窗口\n${context.inputTokens.toLocaleString()} / ${context.maxTokens.toLocaleString()} tok`
        : '等待模型上报输入量';
    return <>
        <div role="group" aria-label="模型用量" className="max-xl:order-last max-xl:w-full max-xl:border-t border-hairline xl:mx-2 xl:border-l xl:pl-2">
            <button type="button" aria-label="查看模型用量详情" aria-haspopup="dialog" aria-expanded={open} onClick={() => setOpen(true)}
                className="flex w-full min-h-11 items-center justify-evenly gap-1 rounded-lg py-1 text-xs tabular-nums text-t1 whitespace-nowrap hover:bg-hover2 focus-visible:ring-2 focus-visible:ring-accent2-ring min-[375px]:gap-2 min-[375px]:text-[13px] xl:gap-3 xl:px-2">
                <span className="grid gap-0.5 text-left">
                    <span className="flex items-center gap-1" title="本轮有效流式请求的输出总量除以接收总时长，从响应体首字节计至流结束">
                        <Gauge size={14} className="hidden min-[375px]:block text-t2" aria-hidden />
                        {speed && speed > 0 && Number.isFinite(speed) ? compact.format(speed) : '—'} tok/s
                    </span>
                    <span title={contextTitle}><span className="text-t2">上下文 </span>{share(context?.inputTokens, context?.maxTokens)}</span>
                </span>
                <span className="grid gap-0.5 border-x border-hairline px-1.5 min-[375px]:px-3"
                    title={hit === '—' ? '本轮暂无完整缓存数据' : '缓存读取量占本轮已上报输入量的比例'}>
                    <span className="text-t2"><span className="hidden min-[375px]:inline">缓存</span>命中</span>{hit}
                </span>
                <span className="grid grid-cols-[auto_auto_auto] gap-x-1.5 gap-y-0.5 min-[375px]:gap-x-2">
                    <UsageRow label="本轮" totals={turn} />
                    <UsageRow label="会话" totals={session} />
                </span>
            </button>
        </div>
        <Dialog title="模型用量" open={open} onClose={() => setOpen(false)} className="w-full max-w-lg">
            <div className="space-y-3 overflow-y-auto p-4 text-sm text-t1">
                {failed ? <div role="alert">
                    用量暂不可用
                    <button type="button" onClick={retry} className="ml-2 min-h-11 px-2 font-medium text-accent2-ink hover:underline">重试读取用量</button>
                </div> : !session ? <p role="status">正在读取用量…</p> : <>
                    <UsageDetail label="本轮" totals={turn} />
                    <UsageDetail label="会话" totals={session} />
                    <p className="whitespace-pre-line text-t2">{contextTitle}</p>
                    <p className="text-xs leading-5 text-t2">包含子任务和重试。缓存已计入输入。美元费用取自预算账本，人民币费用按各次请求的 API 参考价独立估算，未计套餐折扣。缺少用量或价格时显示“—”或“费用未知”。</p>
                    {open && <Breakdown sessionId={sessionId} totals={session} />}
                </>}
            </div>
        </Dialog>
    </>;
}
