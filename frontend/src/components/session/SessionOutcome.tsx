import { useEffect, useState, type ReactNode } from 'react';
import { ChevronDown, RefreshCw } from 'lucide-react';
import { useMessageStore } from '@/store/messageStore';
import { useSessionStore } from '@/store/sessionStore';
import { useMessageNavigationStore } from '@/store/messageNavigationStore';
import { loadOutcome, type Criterion, type TaskOutcome } from './taskOutcome';
import { SessionEvidenceHistory } from '@/components/verify/MobileApprovalSheet';
import { FileChangesDashboard } from '@/components/dashboard/FileChangesDashboard';
import { DeliveryFiles } from './DeliveryFiles';
import { ContinuationReview, exitReasonLabel } from './ContinuationReview';

const statuses = new Map([
    ['NOT_APPLICABLE', '不适用'], ['PASSED', '已通过'], ['FAILED', '未通过'], ['PARTIAL', '部分核验'], ['STALE', '需重新核验'], ['NOT_VERIFIED', '未核验'],
    ['completed', '执行已结束'], ['failed', '执行失败'], ['cancelled', '已取消'], ['interrupted', '已中断'],
    ['running', '运行中'], ['queued', '排队中'], ['waitingDependencies', '等待依赖'], ['waitingInteraction', '等待交互'], ['cancelling', '取消中'],
]);
const label = (status: string) => statuses.get(status) ?? '状态未知';
const control = 'inline-flex min-h-10 items-center gap-1.5 rounded px-1.5 text-sm text-accent2-ink hover:bg-hover2';

function Section({ title, children }: { title: string; children: ReactNode }) {
    const [open, setOpen] = useState(false);
    return <div className="border-t border-hairline">
        <button type="button" aria-expanded={open} onClick={() => setOpen(!open)}
            className="flex min-h-11 w-full items-center justify-between text-left text-sm font-medium hover:bg-hover2">
            {title}<ChevronDown size={16} className={open ? 'rotate-180' : ''} aria-hidden />
        </button>
        {open && <div className="space-y-2 pb-3">{children}</div>}
    </div>;
}

const decisions = new Map([
    ['verified', 'passed'], ['failed', 'failed'], ['inconclusive', 'partial'], ['unavailable', 'partial'],
]);

type Review = { data: TaskOutcome; sessionId: string; refresh: () => void };

function EvidenceBinding({ row, review }: { row: Criterion; review: Review }) {
    const { data, sessionId, refresh } = review;
    const [selection, select] = useState('');
    const [saving, setSaving] = useState(false);
    const [error, setError] = useState('');
    const options = data.verification.evidence.filter(item =>
        (item.origin === 'machine' || item.origin === 'human') && decisions.has(item.verdict));
    if (!row.id || !options.length || data.verification.readOnly) return null;
    const item = options.find(bundle => bundle.bundleId === selection);
    const status = item && decisions.get(item.verdict);
    async function save() {
        if (!item || !status || saving) return;
        setSaving(true);
        setError('');
        try {
            const response = await fetch(`/api/workbench/${encodeURIComponent(data.id)}`, {
                method: 'PUT',
                headers: { 'Content-Type': 'application/json', 'X-Session-Id': sessionId },
                body: JSON.stringify({ criteria: [{ criterionId: row.id, status,
                    evidenceBundleId: item.bundleId, evidenceVersion: item.version }] }),
            });
            if (response.ok) refresh();
            else setError(response.status === 403 ? '此入口仅可查看，请在桌面端绑定。' : '绑定未完成，请刷新后核对要求与证据。');
        } catch { setError('暂时无法确认绑定结果，请刷新记录。'); }
        finally { setSaving(false); }
    }
    return <div className="mt-2 space-y-1">
        <select className="w-full rounded border border-hairline bg-sunken2 p-1" aria-label={`选择证据 · ${row.text}`}
            value={selection} onChange={event => select(event.target.value)} disabled={saving}>
            <option value="">选择支持本项要求的证据</option>
            {options.map(bundle => <option key={bundle.bundleId} value={bundle.bundleId}>
                {bundle.bundleId === row.candidateEvidenceBundleId ? '候选 · ' : ''}
                {bundle.claim || bundle.kind} · {label(decisions.get(bundle.verdict)!.toUpperCase())} · {bundle.bundleId}
            </option>)}
        </select>
        {item && <p className="text-xs">{item.steps.join(' · ')}</p>}
        <button type="button" className={control} disabled={saving || !status} onClick={() => void save()}>
            {saving ? '正在绑定…' : status ? `确认绑定为${label(status.toUpperCase())}` : '绑定证据'}
        </button>
        {error && <p role="alert">{error}</p>}
    </div>;
}

function Checks({ rows, review }: { rows: Criterion[]; review?: Review }) {
    return <ul className="space-y-2">{rows.map((row, index) => <li key={row.id ?? index} className="rounded-lg bg-sunken2 p-2">
        <div className="flex justify-between gap-2">
            <span>{row.text}</span><span className="shrink-0 font-medium">{label(row.status)}</span>
        </div>
        {row.detail && <p className="text-xs text-t2">{row.detail}</p>}
        {row.evidenceBundleId && <code className="text-xs text-t2">证据 {row.evidenceBundleId}</code>}
        {review && <EvidenceBinding row={row} review={review} />}
    </li>)}</ul>;
}

function Sources({ research }: Pick<TaskOutcome, 'research'>) {
    const excerpts = new Map<string, string[]>();
    for (const finding of research.findings) {
        const list = excerpts.get(finding.sourceId) ?? [];
        list.push(finding.excerpt);
        excerpts.set(finding.sourceId, list);
    }
    return <>
        {research.truncated && <p>来源记录已截断。</p>}
        <ol className="space-y-2">{research.sources.map(source =>
            <li key={source.sourceId} className="rounded bg-sunken2 p-2">
                <strong>{source.title || '无标题'}</strong>{source.truncated && ' · 摘录已截断'}
                <p className="select-text break-all text-xs text-t2">{source.url}</p>
                {excerpts.get(source.sourceId)?.map((excerpt, index) => <p key={index}>{excerpt}</p>)}
            </li>)}</ol>
    </>;
}

const invocationLabels = new Map([
    ['succeeded', '已成功'], ['failed', '调用失败'], ['cancelled', '已取消'], ['interrupted', '已中断'],
]);
const cleanupLabels = new Map([
    ['notRequired', '无需清理'], ['confirmed', '清理已确认'], ['pending', '等待清理'], ['unconfirmed', '清理未确认'],
]);

function ToolHistory({ history, root }: { history: NonNullable<TaskOutcome['history']>; root: string }) {
    return <Section title={`最近工具记录 · 共 ${history.total} 条`}>
        <p className="text-xs text-t2">本轮主任务与子任务已结束的工具调用，按结束时间倒序列出最近 {history.activities.length} 条。</p>
        <ol className="max-h-80 divide-y divide-hairline overflow-y-auto">{history.activities.map(row =>
            <li key={row.id} className="space-y-1 py-2">
                <div className="flex flex-wrap justify-between gap-x-2">
                    <strong>{row.toolName}</strong>
                    {row.sideEffectClass === 'write' && <span>可写操作</span>}
                    {row.sideEffectClass === 'unknown' && <span>影响未知</span>}
                    <span className={row.status === 'failed' ? 'text-err' : ''}>
                        {invocationLabels.get(row.status) ?? '调用状态未知'}
                    </span>
                    <span className={row.cleanupStatus === 'unconfirmed' ? 'text-warn' : ''}>
                        {cleanupLabels.get(row.cleanupStatus) ?? '清理状态未知'}
                    </span>
                </div>
                <p className="text-xs text-t2">{row.runId === root ? '主任务' : '子任务'} · {row.timestamp == null ? '时间未知' : new Date(row.timestamp).toLocaleString()}
                    {' · '}{row.durationMs === null ? '耗时未知' : `${row.durationMs} ms`} · 交付文件 {row.fileCount}
                    {row.errorCode && <code> · {row.errorCode}</code>}
                </p>
            </li>)}</ol>
    </Section>;
}

function Report({ data, sessionId, refresh, onClose }: Review & { onClose: () => void }) {
    const { verification: checks, summary, result, delivery, previous } = data;
    const matched = delivery.files.filter(file => file.verified).length;
    const accepted = checks.business.filter(row => row.status === 'PASSED').length;
    const hasResult = useMessageStore(state => state.messages.some(message => message.uuid === result?.messageId));
    const jump = () => {
        const navigation = useMessageNavigationStore.getState();
        if (!result || navigation.activeSessionId !== sessionId) return;
        navigation.openMessage(result.messageId);
        onClose();
    };
    return <>
        <div className="rounded-lg bg-sunken2 p-3">
            <div className="flex flex-wrap justify-between gap-2">
                <strong>{label(data.status)}</strong><span className="text-t2">核验 · {label(checks.overall)}</span>
            </div>
            <p className="mt-1">{result ? '模型已回复' : '暂无本轮回复'} · {data.history
                ? `工具调用已结束 ${data.history.total} 次` : '工具记录未知'}</p>
            <p>{delivery.files.length
                ? `文件内容一致 ${matched}/${delivery.files.length}`
                : delivery.stale ? '交付文件未能复核' : '本轮无交付文件记录'}
                {delivery.stale && delivery.files.length > 0 && ' · 需重新核验'}</p>
            <p>{checks.business.length ? `业务要求已通过 ${accepted}/${checks.business.length}` : '暂无独立业务要求'}</p>
            <p className="text-xs text-t2">Run {data.id}</p>
            {data.exitReason && <p>结束原因 · {exitReasonLabel(data.exitReason)}</p>}
            {data.failure && data.failure !== data.exitReason && <p className="mt-2 text-err">{data.failure}</p>}
            {data.pending > 0 && <p>{data.pending} 项待处理，请返回对话查看。</p>}
            {data.tools.length > 0 && <p>未结束工具 · {data.tools.join('、')}</p>}
            {!data.exact && <p>本轮缺少消息绑定，未引用其他轮次的回复。</p>}
        </div>
        <ContinuationReview data={data} sessionId={sessionId} onClose={onClose} />
        {data.request && <Section title="本轮要求"><p className="whitespace-pre-wrap">{data.request.text}</p></Section>}
        {result && <div className="space-y-2">
            <h4 className="font-medium">模型回复摘要</h4>
            {summary.conclusion && <p className="whitespace-pre-wrap">{summary.conclusion}</p>}
            {([['模型报告的结果', summary.completed], ['问题与限制', summary.issues], ['下一步', summary.nextSteps]] as const)
                .map(([title, items]) => items.length > 0 && <div key={title}>
                    <strong>{title}</strong>
                    <ul className="list-disc pl-5">{items.map((item, i) => <li key={i}>{item}</li>)}</ul>
                </div>)}
            <Section title="回复原文">
                <p className="whitespace-pre-wrap">{result.text}</p>
                {hasResult && <button className={control} type="button" onClick={jump}>定位到对话</button>}
            </Section>
        </div>}
        <Section title={`要求核验 · ${checks.business.length} 项要求 / ${checks.technical.length} 项技术检查`}>
            {checks.business.length ? <Checks rows={checks.business} review={{ data, sessionId, refresh }} /> : <p>本轮没有提取到独立要求。</p>}
            <p className="font-medium">技术检查</p>
            <Checks rows={checks.technical} />
            {checks.evidence.map(bundle => <div className="text-xs text-t2" key={bundle.bundleId}>
                <code>证据 {bundle.bundleId}</code>
                <p>{bundle.kind} · {bundle.origin === 'modelAssertion' ? '模型陈述，不能独立核验' : bundle.origin} · {bundle.verdict}</p>
                {bundle.claim && <p>{bundle.claim}</p>}
                {bundle.baseline && <p>{bundle.baseline}</p>}
                {bundle.steps.length > 0 && <p>{bundle.steps.join(' · ')}</p>}
            </div>)}
        </Section>
        {data.history && <ToolHistory root={data.id} history={data.history} />}
        <Section title={`本轮交付 · ${data.delivery.files.length} 个文件`}>
            <DeliveryFiles sessionId={sessionId} delivery={data.delivery} />
        </Section>
        {data.research.sources.length > 0 && <Section title={`调研来源 · ${data.research.sources.length} 条`}>
            <Sources research={data.research} />
        </Section>}
        {previous && <Section title="上次可用交付（历史）">
            <p className="text-xs text-t2">历史 Run {previous.id}</p>
            <DeliveryFiles sessionId={sessionId} delivery={previous.delivery} />
            {previous.result && <p className="whitespace-pre-wrap">{previous.result.text}</p>}
        </Section>}
    </>;
}

type LoadState = { kind: 'loading' | 'error' | 'timeout' } | { kind: 'ready'; data: TaskOutcome | null };

/** Mounted only while the dialog is open. Refresh on execution boundaries,
 * never poll a disk-integrity check or issue new requests for token deltas. */
export function SessionOutcome({ sessionId, onClose }: { sessionId: string; onClose: () => void }) {
    const status = useSessionStore(state => state.status);
    const [refresh, setRefresh] = useState(0);
    const [state, setState] = useState<LoadState>({ kind: 'loading' });
    useEffect(() => {
        const controller = new AbortController();
        const { signal } = controller;
        setState({ kind: 'loading' });
        const timer = window.setTimeout(() => {
            controller.abort();
            setState({ kind: 'timeout' });
        }, 20000);
        void loadOutcome(sessionId, signal)
            .then(data => { if (!signal.aborted) setState({ kind: 'ready', data }); })
            .catch(() => { if (!signal.aborted) setState({ kind: 'error' }); })
            .finally(() => window.clearTimeout(timer));
        return () => { controller.abort(); window.clearTimeout(timer); };
    }, [sessionId, refresh, status]);

    return <section aria-label="最近一次任务" className="space-y-2 border-t border-hairline pt-2 text-sm text-t1 [overflow-wrap:anywhere]">
        <div className="flex items-center justify-between">
            <h3 className="text-base font-semibold">最近一次任务</h3>
            <button className={control} type="button" onClick={() => setRefresh(n => n + 1)} disabled={state.kind === 'loading'}>
                <RefreshCw size={14} aria-hidden />刷新记录
            </button>
        </div>
        {state.kind === 'loading' && <p aria-live="polite">正在读取任务与核验记录…</p>}
        {state.kind === 'error' && <p role="alert">任务记录读取失败，请刷新记录。</p>}
        {state.kind === 'timeout' && <p role="alert">读取任务记录超时，请刷新记录。</p>}
        {state.kind === 'ready' && (state.data
            ? <Report refresh={() => setRefresh(n => n + 1)} data={state.data} sessionId={sessionId} onClose={onClose} />
            : <p>该会话尚无任务记录。</p>)}
        <Section title="网页与接口验证失败记录">
            <SessionEvidenceHistory sessionId={sessionId} />
        </Section>
        <Section title="会话文件检查点比较">
            <div className="h-80 min-w-0">
                <FileChangesDashboard key={sessionId} sessionId={sessionId} />
            </div>
        </Section>
    </section>;
}
