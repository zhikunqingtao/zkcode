import { useEffect, useState } from 'react';
import { Dialog } from '@/components/ui/Dialog';
import { useEvidenceStore, type VerifyAttention } from '@/store/evidenceStore';
import { useSessionStore } from '@/store/sessionStore';
import { EvidenceBundleView } from './EvidenceBundleView';

const action = 'min-h-11 rounded-lg px-2 text-sm text-accent2-ink hover:bg-hover2';

function EvidenceList({ rows, onRead }: { rows: VerifyAttention[]; onRead?: (id: string) => void }) {
    const [selected, setSelected] = useState<string | null>(null);
    return <ul className="space-y-2">
        {rows.map(row => <li key={row.bundleId} className="rounded-lg border border-hairline p-2 [overflow-wrap:anywhere]">
            <div className="text-sm font-medium text-t1">验证失败记录 · {new Date(row.timestamp).toLocaleString()}</div>
            <div className="select-text text-xs text-t2">Run {row.runId} · 证据 {row.bundleId}</div>
            <div className="flex flex-wrap justify-between">
                <button type="button" className={action} aria-expanded={selected === row.bundleId}
                    onClick={() => setSelected(selected === row.bundleId ? null : row.bundleId)}>
                    {selected === row.bundleId ? '收起证据' : '查看证据'}
                </button>
                {onRead && <button type="button" className={action} onClick={() => onRead(row.bundleId)}>标为已读</button>}
            </div>
            {selected === row.bundleId && <EvidenceBundleView bundleId={row.bundleId} attention={row} />}
        </li>)}
    </ul>;
}

/** Inline in both composer layouts. Do not interrupt typing or cover approval controls. */
export function MobileApprovalSheet() {
    const sessionId = useSessionStore(state => state.sessionId);
    const rows = useEvidenceStore(state => state.attentions);
    if (!sessionId || !rows.length || rows.some(row => row.sessionId !== sessionId)) return null;
    return <AttentionDialog key={sessionId} rows={rows} />;
}

function AttentionDialog({ rows }: { rows: VerifyAttention[] }) {
    const [open, setOpen] = useState(false);
    return <>
        <div role="status" className="px-3">
            <button type="button" aria-haspopup="dialog" aria-expanded={open} onClick={() => setOpen(true)}
                className="min-h-11 w-full rounded-lg bg-warnsoft px-2 text-sm font-medium text-warnstrong hover:underline">
                验证失败提醒 · {rows.length} 条待查看
            </button>
        </div>
        <Dialog open={open} onClose={() => setOpen(false)} title="验证失败提醒"
            className="flex max-h-[90dvh] w-full max-w-xl flex-col">
            <div className="min-h-0 space-y-2 overflow-y-auto p-4">
                <p className="text-sm text-t2">仅显示最近 50 条提醒。标为已读只关闭本地提醒。历史记录可在会话详情中查看。</p>
                <EvidenceList rows={rows} onRead={useEvidenceStore.getState().dismissAttention} />
            </div>
        </Dialog>
    </>;
}

/** REST supplies current effective verdicts. Do not reconstruct a pending
 * notification queue from an old session or retry any verification. */
export function SessionEvidenceHistory({ sessionId }: { sessionId: string }) {
    const selected = useSessionStore(state => state.sessionId);
    const { loading, error, historySessionId, sessionBundles, fetchSessionBundles } = useEvidenceStore();
    const [refresh, setRefresh] = useState(0);
    useEffect(() => {
        if (selected === sessionId) return fetchSessionBundles(sessionId);
    }, [sessionId, selected, refresh, fetchSessionBundles]);
    if (!selected || selected !== sessionId) return null;
    return <>
        <button type="button" disabled={loading} className={action} onClick={() => setRefresh(n => n + 1)}>刷新验证记录</button>
        {loading ? <p role="status">读取中…</p> : error ? <p role="alert">{error}</p>
            : historySessionId !== sessionId ? <p>验证记录尚未读取或已失效，请刷新验证记录。</p>
            : sessionBundles.length === 0 ? <p>本会话未查到机器判定失败的网页或接口验证记录。</p>
            : <EvidenceList rows={sessionBundles} />}
    </>;
}
