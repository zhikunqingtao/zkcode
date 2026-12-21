/**
 * EvidenceBundleView — RV-4 证据包详情展示
 *
 * 设计风格对齐 JourneyVerifyPanel：
 * - 紧凑面板：border rounded-[10px] p-4
 * - 状态色：verified=green / failed=red / inconclusive=amber / running=blue
 * - 按 EvidenceItem.type 分组展示，提供 tabs 切换
 *
 * 每个详情实例独立管理请求与展示状态；按 ID 复用最近一个成功加载的证据包。
 */

import React, { createContext, useContext, useEffect, useMemo, useState } from 'react';
import { useSessionStore } from '@/store/sessionStore';
import { isEvidenceBundle, isFailedJourney, useEvidenceStore, type VerifyAttention } from '@/store/evidenceStore';
import type { EvidenceBundle, EvidenceItem } from '@/store/evidenceStore';

const EvidenceSessionContext = createContext<string | null>(null);

interface EvidenceBundleViewProps {
    bundleId: string;
    attention?: VerifyAttention;
    /** Activity cards require a fresh, Run-bound read, independent of the shared viewer. */
    expectedRunId?: string;
}

const ITEM_TYPE_LABELS: Record<string, string> = {
    screenshot: 'Screenshots',
    browser_journey_step: '网页步骤',
    http_journey_step: '接口步骤',
    semantic_snapshot: '页面快照',
    journey_recording: '录制记录',
    command: 'Commands',
    engineering_check: '工程检查',
    console: 'Console',
    test: 'Tests',
    video: 'Videos',
    har: 'Network',
    diff: 'Diffs',
};

export function EvidenceBundleView({ bundleId, attention, expectedRunId }: EvidenceBundleViewProps) {
    const sessionId = useSessionStore(state => state.sessionId);
    const revision = useEvidenceStore(state => state.revision);
    if (!sessionId || !bundleId || bundleId === '.' || bundleId === '..') return null;
    if (attention && (attention.sessionId !== sessionId || attention.bundleId !== bundleId)) return null;
    return <EvidenceBundleLoader key={JSON.stringify([revision, sessionId, bundleId, attention?.runId, expectedRunId])}
        sessionId={sessionId} bundleId={bundleId} attention={attention} expectedRunId={expectedRunId} />;
}

type EvidenceLoadState =
    | { status: 'loading' }
    | { status: 'success'; bundle: EvidenceBundle }
    | { status: 'error'; message: string };

const EvidenceBundleLoader = ({ sessionId, bundleId, attention, expectedRunId }: EvidenceBundleViewProps & { sessionId: string }) => {
    // Freeze one cache snapshot for this mount; shared cache updates must not affect this viewer.
    const [cachedBundle] = useState(() => {
        const cached = useEvidenceStore.getState().currentBundle;
        return !expectedRunId && !attention && cached?.bundleId === bundleId && cached.sessionId === sessionId ? cached : null;
    });
    const [state, setState] = useState<EvidenceLoadState>(() => cachedBundle
        ? { status: 'success', bundle: cachedBundle }
        : { status: 'loading' });

    useEffect(() => {
        if (cachedBundle) return;
        const controller = new AbortController();
        let active = true;
        const timer = window.setTimeout(() => {
            active = false;
            controller.abort();
            setState({ status: 'error', message: '请求超时，请收起后重新查看。' });
        }, 15000);
        void (async () => {
            try {
                const response = await fetch(`/api/evidence/${encodeURIComponent(bundleId)}`, {
                    signal: controller.signal, cache: 'no-store', redirect: 'error',
                    headers: { 'X-Session-Id': sessionId },
                });
                if (!active) return;
                if (!response.ok) {
                    if (attention && response.status === 403) throw new Error('当前会话无权读取此证据。');
                    if (attention && response.status === 404) throw new Error('这份证据已不可用。');
                    throw new Error(`HTTP ${response.status}`);
                }
                // JSON parse errors can contain a raw fragment of the response.
                const data: unknown = await response.json().catch(() => { throw new Error('证据格式无效。'); });
                if (!active) return;
                if (useSessionStore.getState().sessionId !== sessionId) return;
                if (!isEvidenceBundle(data, sessionId) || data.bundleId !== bundleId) {
                    throw new Error('Evidence bundle identity mismatch');
                }
                if (expectedRunId && (data.runId !== expectedRunId || data.origin !== 'machine')) {
                    throw new Error('证据与此运行记录不匹配。');
                }
                if (attention && (data.runId !== attention.runId || !isFailedJourney(data))) {
                    throw new Error('提醒已失效或证据归属、判定已变化。');
                }
                setState({ status: 'success', bundle: data });
                if (!expectedRunId && !attention) useEvidenceStore.setState({ currentBundle: data });
            } catch (error) {
                if (active) {
                    setState({ status: 'error', message: error instanceof Error
                        ? error.message : 'Failed to load evidence bundle' });
                }
            } finally {
                window.clearTimeout(timer);
            }
        })();
        return () => {
            window.clearTimeout(timer);
            active = false;
            controller.abort();
        };
    }, [sessionId, bundleId, cachedBundle, attention, expectedRunId]);

    const currentBundle = state.status === 'success' ? state.bundle : null;
    const grouped = useMemo(() => groupByType(currentBundle?.items ?? []), [currentBundle]);
    const groupKeys = useMemo(() => Object.keys(grouped), [grouped]);
    const [selectedTab, setSelectedTab] = useState<string | null>(null);
    const activeTab = selectedTab !== null && groupKeys.includes(selectedTab)
        ? selectedTab : groupKeys[0] ?? null;

    if (state.status === 'loading') {
        return (
            <div className="evidence-bundle-view border rounded-[14px] p-4 mt-2 text-[13px] text-t2">
                Loading evidence bundle…
            </div>
        );
    }

    if (state.status === 'error') {
        return (
            <div role="alert" className="evidence-bundle-view border rounded-[14px] p-4 mt-2 text-[13px] text-err bg-errsoft">
                {attention ? '验证记录暂不可用 · ' : 'Failed to load evidence bundle: '}{state.message}
            </div>
        );
    }

    if (!currentBundle) return null;

    const activeItems = activeTab ? grouped[activeTab] ?? [] : [];

    return (
        <div className="evidence-bundle-view border rounded-[14px] p-4 mt-2">
            <Header bundle={currentBundle} />

            {groupKeys.length === 0 ? (
                <div className="mt-3 text-[13px] text-t2">No evidence items.</div>
            ) : (
                <>
                    <div className="flex flex-wrap gap-1 mt-3 border-b pb-2">
                        {groupKeys.map((key) => (
                            <button
                                key={key}
                                type="button"
                                onClick={() => setSelectedTab(key)}
                                className={
                                    'px-2 py-0.5 text-[13px] rounded-sm transition-colors ' +
                                    (activeTab === key
                                        ? 'bg-accent2-soft text-accent2-ink font-medium'
                                        : 'text-t2 hover:bg-surface2')
                                }
                            >
                                {(Object.prototype.hasOwnProperty.call(ITEM_TYPE_LABELS, key) ? ITEM_TYPE_LABELS[key] : capitalize(key))}
                                <span className="ml-1 text-t2">
                                    ({grouped[key].length})
                                </span>
                            </button>
                        ))}
                    </div>

                    <div className="mt-3">
                        <EvidenceSessionContext.Provider value={currentBundle.sessionId}><ItemGroupRenderer type={activeTab ?? ''} items={activeItems} /></EvidenceSessionContext.Provider>
                    </div>
                </>
            )}
        </div>
    );
};

// ==================== Header ====================

const Header: React.FC<{ bundle: EvidenceBundle }> = ({ bundle }) => (
    <div>
        <div className="flex items-center justify-between gap-2">
            <div className="min-w-0">
                <div className="flex items-center gap-2">
                    <span className="text-[13px] text-t2">{bundle.origin === 'machine' ? 'Machine evidence' : bundle.origin === 'human' ? 'Human review' : 'Model assertion'}</span>
                <h3 className="truncate text-base font-semibold">
                        {bundle.claim || `Evidence Bundle ${shortId(bundle.bundleId)}`}
                    </h3>
                    <span className="px-1.5 py-0.5 text-[13px] rounded-sm bg-surface2 text-t2 uppercase">
                        {bundle.kind}
                    </span>
                </div>
                <div className="text-[13px] text-t2 mt-0.5 font-mono truncate">
                    {shortId(bundle.bundleId)} · {formatTimestamp(bundle.createdAt)}
                </div>
            </div>
            <VerdictBadge verdict={bundle.verdict} />
        </div>
        {scopeNote(bundle) && (
            <p className="mt-2 text-[13px] text-t2">{scopeNote(bundle)}</p>
        )}
    </div>
);

/** 有限范围口径：正向结论只限定在可识别的检查范围；未知值不崩溃、不显示 undefined。 */
function scopeNote(bundle: EvidenceBundle): string | null {
    const v = (bundle.verdict || '').toLowerCase();
    if (v === 'verified' || v === 'passed') {
        return ['journey', 'browser_journey', 'http_journey'].includes(bundle.kind) && bundle.items?.length > 0
            ? '范围有限：仅表示所列步骤在该次执行中通过'
            : '该记录标记为通过；检查覆盖范围未知';
    }
    if (v === 'unavailable') return '该次检查未执行，不能据此判定通过';
    if (v === 'stale') return '证据已过期，不能据此判定当前工作区通过';
    if (v === 'inconclusive') return '结论不确定，不能据此判定通过';
    if (v === 'failed') return null;
    return '范围未知，不能据此判定通过';
}

const VerdictBadge: React.FC<{ verdict: string }> = ({ verdict }) => {
    const v = (verdict || '').toLowerCase();
    if (v === 'verified' || v === 'passed') {
        return <span className="px-2 py-0.5 text-[13px] rounded-sm bg-oksoft text-ok">Verified</span>;
    }
    if (v === 'failed') {
        return <span className="px-2 py-0.5 text-[13px] rounded-sm bg-errsoft text-err">Failed</span>;
    }
    if (v === 'inconclusive') {
        return <span className="px-2 py-0.5 text-[13px] rounded-sm bg-warnsoft text-warn">Inconclusive</span>;
    }
    if (v === 'stale') {
        return <span className="px-2 py-0.5 text-[13px] rounded-sm bg-warnsoft text-warn">Stale</span>;
    }
    if (v === 'unavailable') {
        return <span className="px-2 py-0.5 text-[13px] rounded-sm bg-warnsoft text-warn">Unavailable</span>;
    }
    return <span className="px-2 py-0.5 text-[13px] rounded-sm bg-accent2-soft text-accent2-ink">Unknown</span>;
};

// ==================== Item Group Renderer ====================

const ItemGroupRenderer: React.FC<{ type: string; items: EvidenceItem[] }> = ({ type, items }) => {
    if (items.length === 0) {
        return <div className="text-[13px] text-t2">No items.</div>;
    }
    switch (type) {
        case 'browser_journey_step':
            return <div className="space-y-2">{items.map(item => item.blobSha256
                ? <ScreenshotCard key={item.id} item={item} />
                : <div key={item.id} className="rounded border border-hairline p-2 text-sm">
                    <p>{item.summary ?? shortId(item.id)}</p>
                    <StepEvidenceDetails item={item} />
                    {nonEmptyString(item.meta?.screenshot_archive_error) &&
                        <p className="text-warn">截图未能归档 · {nonEmptyString(item.meta?.screenshot_archive_error)}</p>}
                </div>)}</div>;
        case 'http_journey_step':
        case 'semantic_snapshot':
        case 'journey_recording':
            return <ul className="space-y-2 text-sm">{items.map(item => <li key={item.id}>
                <p>{item.summary ?? shortId(item.id)}</p>
                {item.blobSha256 && <EvidenceBlobDownload sha={item.blobSha256} />}
            </li>)}</ul>;
        case 'screenshot':
            return <ScreenshotGrid items={items} />;
        case 'command':
            return <CommandList items={items} />;
        case 'console':
            return <ConsoleList items={items} />;
        case 'test':
            return <TestList items={items} />;
        case 'video':
            return <VideoList items={items} />;
        case 'har':
            return <HarTable items={items} />;
        case 'diff':
            return <DiffList items={items} />;
        default:
            return <GenericList items={items} />;
    }
};

// ---- screenshot ----
const ScreenshotGrid: React.FC<{ items: EvidenceItem[] }> = ({ items }) => (
    <div className="grid grid-cols-2 md:grid-cols-3 gap-2">
        {items.map((item) => <ScreenshotCard key={item.id} item={item} />)}
    </div>
);

const ScreenshotCard: React.FC<{ item: EvidenceItem }> = ({ item }) => {
    const candidate = pickImageSrc(item);
    const sessionId = useContext(EvidenceSessionContext);
    const [authorizedSrc, setAuthorizedSrc] = useState<string | null>(null);
    const [previewError, setPreviewError] = useState(false);
    useEffect(() => {
        if (!candidate?.startsWith('/api/evidence/')) return;
        const controller = new AbortController(); let url: string | null = null; let active = true;
        setAuthorizedSrc(null); setPreviewError(false);
        void fetch(candidate, { signal: controller.signal, cache: 'no-store', redirect: 'error', headers: { 'X-Session-Id': sessionId ?? '' } })
            .then(async response => {
                if (!response.ok) throw new Error('Screenshot unavailable');
                const blob = await response.blob();
                if (!['image/png', 'image/jpeg'].includes(blob.type)) throw new Error('Unsupported screenshot');
                if (active) { url = URL.createObjectURL(blob); setAuthorizedSrc(url); }
            }).catch(() => { if (active) setPreviewError(true); });
        return () => { active = false; controller.abort(); if (url) URL.revokeObjectURL(url); };
    }, [candidate, sessionId]);
    const src = candidate?.startsWith('/api/evidence/') ? authorizedSrc : candidate;
    const [failedSrc, setFailedSrc] = useState<string | null>(null);
    const unreadable = previewError || (src !== null && src === failedSrc);
    return (
        <div className="border rounded-sm overflow-hidden bg-surface2">
            {src && !unreadable ? (
                <img
                    src={src}
                    alt={item.summary ?? 'screenshot'}
                    className="w-full h-24 object-cover"
                    loading="lazy"
                    onError={() => setFailedSrc(src)}
                />
            ) : (
                <div className="w-full min-h-24 p-2 flex items-center justify-center text-[13px] text-t2">
                    {unreadable ? '截图不可读取：文件缺失、损坏或加载失败' : '无截图预览'}
                </div>
            )}
            <div className="px-1.5 py-1 text-[13px] text-t2 break-words">
                {item.summary ?? shortId(item.id)}
            </div>
            <StepEvidenceDetails item={item} missingScreenshot={!src} unreadableScreenshot={unreadable} />
        </div>
    );
};

/** Journey facts remain separate from the verdict, including when no image was saved. */
const StepEvidenceDetails: React.FC<{
    item: EvidenceItem;
    missingScreenshot?: boolean;
    unreadableScreenshot?: boolean;
}> = ({ item, missingScreenshot = false, unreadableScreenshot = false }) => {
    const meta = item.meta ?? {};
    const method = nonEmptyString(meta.method);
    const warning = nonEmptyString(meta.warning);
    const isInteraction = meta.action === 'click' || meta.action === 'type';
    const status = nonEmptyString(meta.screenshotStatus);
    const reason = nonEmptyString(meta.screenshotReason);
    const missing = missingScreenshot || (status !== null && status !== 'stored') || reason !== null;
    const mime = nonEmptyString(meta.mime);
    const bytes = typeof meta.bytes === 'number' && Number.isFinite(meta.bytes) && meta.bytes >= 0 ? meta.bytes : null;
    const screenshotDetails = [mime, bytes !== null ? `${bytes} 字节` : null].filter(Boolean).join('，');
    const gapLabel = status === 'invalid' ? '截图无效'
        : status === 'limit_exceeded' ? '截图未保存（超出限额）' : '截图缺失';
    if (!method && !warning && !isInteraction && !missing && !status) return null;

    return (
        <div className="px-2 py-1 space-y-1 text-[13px] text-t2 break-words">
            {(method || isInteraction) && <p>{method ? `执行方式：${method}` : '执行方式未记录'}</p>}
            {warning && <p className="text-warn">{warning}</p>}
            {method === 'js_fallback' && (
                <p className="text-warn">此次操作使用 JS fallback，不能单独证明原生用户交互可用。</p>
            )}
            {missing ? (
                <p className="text-warn">{gapLabel}：{screenshotReasonLabel(reason)}</p>
            ) : status === 'stored' && (
                <p>{unreadableScreenshot ? '归档记录存在，当前无法读取' : '截图已归档'}{screenshotDetails ? `（${screenshotDetails}）` : ''}</p>
            )}
        </div>
    );
};

// ---- command ----
const CommandList: React.FC<{ items: EvidenceItem[] }> = ({ items }) => (
    <div className="space-y-2">
        {items.map((item) => {
            const exitCode = typeof item.meta?.exitCode === 'number' ? item.meta.exitCode : null;
            const cmd = nonEmptyString(item.meta?.command) ?? item.summary ?? '';
            const stdout = nonEmptyString(item.meta?.stdout) ?? '';
            return (
                <div key={item.id} className="border rounded-sm">
                    <div className="flex items-center justify-between px-2 py-1 bg-surface2 border-b text-[13px]">
                        <span className="font-mono truncate">{cmd || shortId(item.id)}</span>
                        {exitCode !== null && (
                            <span
                                className={
                                    'ml-2 px-1.5 py-0.5 text-[13px] rounded-sm ' +
                                    (exitCode === 0
                                        ? 'bg-oksoft text-ok'
                                        : 'bg-errsoft text-err')
                                }
                            >
                                exit {exitCode}
                            </span>
                        )}
                    </div>
                    {stdout && (
                        <pre className="p-2 text-[13px] font-mono bg-surface2 max-h-32 overflow-auto whitespace-pre-wrap">
                            {stdout}
                        </pre>
                    )}
                    <StepEvidenceDetails item={item} />
                </div>
            );
        })}
    </div>
);

// ---- console ----
const ConsoleList: React.FC<{ items: EvidenceItem[] }> = ({ items }) => (
    <div className="space-y-1">
        {items.map((item) => {
            const level = nonEmptyString(item.meta?.level) ?? 'error';
            const isError = level === 'error' || level === 'severe';
            return (
                <div
                    key={item.id}
                    className={
                        'flex items-start gap-2 px-2 py-1 rounded-sm text-[13px] ' +
                        (isError ? 'bg-errsoft text-err' : 'bg-warnsoft text-warn')
                    }
                >
                    <span className="font-mono uppercase text-[13px] shrink-0 mt-0.5">{level}</span>
                    <span className="font-mono break-all">
                        {item.summary ?? JSON.stringify(item.meta)}
                    </span>
                </div>
            );
        })}
    </div>
);

// ---- test ----
const TestList: React.FC<{ items: EvidenceItem[] }> = ({ items }) => (
    <div className="space-y-1">
        {items.map((item) => {
            const passed = pickBool(item.meta?.passed) ?? pickBool(item.meta?.ok) ?? null;
            const ok = passed === true;
            const fail = passed === false;
            return (
                <div key={item.id} className="flex items-center gap-2 text-[13px]">
                    <span
                        className={ok ? 'text-ok' : fail ? 'text-err' : 'text-t2'}
                    >
                        {ok ? '✓' : fail ? '✗' : '·'}
                    </span>
                    <span className="font-mono truncate">
                        {item.summary ?? nonEmptyString(item.meta?.name) ?? shortId(item.id)}
                    </span>
                    {typeof item.meta?.durationMs === 'number' && (
                        <span className="text-t2 ml-auto">{item.meta.durationMs}ms</span>
                    )}
                </div>
            );
        })}
    </div>
);


const EvidenceBlobDownload: React.FC<{ sha: string }> = ({ sha }) => {
    const sessionId = useContext(EvidenceSessionContext);
    const [busy, setBusy] = useState(false);
    const [error, setError] = useState<string | null>(null);
    const pending = React.useRef<AbortController | null>(null);
    useEffect(() => () => { pending.current?.abort(); }, [sessionId, sha]);
    const download = async () => {
        if (busy || !sessionId || pending.current || !validBlobPath(sha)) return;
        const request = new AbortController();
        pending.current = request;
        setBusy(true); setError(null);
        try {
            const response = await fetch(`/api/evidence/blob/${encodeURIComponent(sha)}`, {
                headers: { 'X-Session-Id': sessionId }, cache: 'no-store', redirect: 'error', signal: request.signal,
            });
            if (!response.ok) throw new Error(`下载失败（HTTP ${response.status}）`);
            const blob = await response.blob();
            if (request.signal.aborted || sessionId !== useSessionStore.getState().sessionId) return;
            const url = URL.createObjectURL(blob);
            const link = document.createElement('a'); link.href = url; link.download = `evidence-${sha}`; link.click();
            setTimeout(() => URL.revokeObjectURL(url), 1000);
        } catch {
            if (!request.signal.aborted) setError('下载证据失败');
        } finally {
            pending.current = null;
            if (!request.signal.aborted) setBusy(false);
        }
    };
    return <><button disabled={busy} onClick={() => void download()} className="text-accent2-ink underline">下载证据</button>{error && <p role="alert">{error}</p>}</>;
};

// ---- video ----
const VideoList: React.FC<{ items: EvidenceItem[] }> = ({ items }) => (
    <div className="space-y-2">
        {items.map((item) => {
            return (
                <div key={item.id} className="border rounded-sm p-2 text-[13px]">
                    <div className="text-t2 mb-1 truncate">
                        {item.summary ?? shortId(item.id)}
                    </div>
                    {item.blobSha256 ? <EvidenceBlobDownload sha={item.blobSha256} /> : (
                        <span className="text-t2">no source</span>
                    )}
                </div>
            );
        })}
    </div>
);

// ---- har ----
const HarTable: React.FC<{ items: EvidenceItem[] }> = ({ items }) => (
    <div className="overflow-x-auto">
        <table className="min-w-full text-[13px]">
            <thead>
                <tr className="text-t2 border-b">
                    <th className="text-left px-2 py-1 font-medium">Method</th>
                    <th className="text-left px-2 py-1 font-medium">URL</th>
                    <th className="text-right px-2 py-1 font-medium">Status</th>
                </tr>
            </thead>
            <tbody>
                {items.map((item) => {
                    const method = nonEmptyString(item.meta?.method) ?? 'GET';
                    const url = nonEmptyString(item.meta?.url) ?? item.summary ?? '';
                    const status = typeof item.meta?.status === 'number' ? item.meta.status : undefined;
                    const ok = typeof status === 'number' && status >= 200 && status < 400;
                    return (
                        <tr key={item.id} className="border-b last:border-b-0">
                            <td className="px-2 py-1 font-mono">{method}</td>
                            <td className="px-2 py-1 font-mono truncate max-w-[280px]">{url}</td>
                            <td
                                className={
                                    'px-2 py-1 text-right font-mono ' +
                                    (status === undefined
                                        ? 'text-t2'
                                        : ok
                                            ? 'text-ok'
                                            : 'text-err')
                                }
                            >
                                {status ?? '—'}
                            </td>
                        </tr>
                    );
                })}
            </tbody>
        </table>
    </div>
);

// ---- diff ----
const DiffList: React.FC<{ items: EvidenceItem[] }> = ({ items }) => (
    <div className="space-y-2">
        {items.map((item) => {
            const patch = nonEmptyString(item.meta?.patch) ?? item.summary ?? '';
            return (
                <div key={item.id} className="border rounded-sm">
                    {item.meta?.path ? (
                        <div className="px-2 py-1 bg-surface2 border-b text-[13px] font-mono truncate">
                            {String(item.meta.path)}
                        </div>
                    ) : null}
                    <pre className="p-2 text-[13px] font-mono bg-surface2 max-h-48 overflow-auto whitespace-pre">
                        {renderDiffWithColor(patch)}
                    </pre>
                </div>
            );
        })}
    </div>
);

const renderDiffWithColor = (patch: string): React.ReactNode =>
    patch.split('\n').map((line, idx) => {
        let cls = 'text-t1';
        if (line.startsWith('+') && !line.startsWith('+++')) cls = 'text-ok';
        else if (line.startsWith('-') && !line.startsWith('---')) cls = 'text-err';
        else if (line.startsWith('@@')) cls = 'text-accent2-ink';
        return (
            <span key={idx} className={cls}>
                {line + '\n'}
            </span>
        );
    });

// ---- generic ----
const GenericList: React.FC<{ items: EvidenceItem[] }> = ({ items }) => (
    <div className="space-y-1">
        {items.map((item) => (
            <div key={item.id} className="text-[13px] border rounded-sm px-2 py-1">
                <div className="font-mono text-t1 truncate">
                    {item.summary ?? shortId(item.id)}
                </div>
                {Object.keys(item.meta ?? {}).length > 0 && (
                    <pre className="mt-1 text-[13px] text-t2 font-mono whitespace-pre-wrap break-all">
                        {safeJsonStringify(item.meta)}
                    </pre>
                )}
            </div>
        ))}
    </div>
);

// ==================== utils ====================

function groupByType(items: EvidenceItem[]): Record<string, EvidenceItem[]> {
    return items.reduce<Record<string, EvidenceItem[]>>((acc, item) => {
        const key = item.type || 'other';
        (acc[key] ??= []).push(item);
        return acc;
    }, Object.create(null));
}

function shortId(id: string | null | undefined): string {
    if (!id) return '—';
    return id.length > 12 ? `${id.slice(0, 8)}…${id.slice(-3)}` : id;
}

function formatTimestamp(iso: string): string {
    const d = new Date(iso);
    if (isNaN(d.getTime())) return iso;
    return d.toLocaleString();
}

function capitalize(s: string): string {
    if (!s) return '';
    return s.charAt(0).toUpperCase() + s.slice(1);
}

function pickBool(v: unknown): boolean | null {
    if (v === true || v === false) return v;
    if (v === 'true' || v === 'pass' || v === 'passed') return true;
    if (v === 'false' || v === 'fail' || v === 'failed') return false;
    return null;
}

function nonEmptyString(value: unknown): string | null {
    return typeof value === 'string' && value.trim().length > 0 ? value : null;
}

function screenshotReasonLabel(reason: string | null): string {
    switch (reason) {
        case null:
        case 'reason_not_recorded': return '原因未记录';
        case 'invalid_base64': return '截图编码无效';
        case 'single_image_limit_5_mib': return '单张截图超过 5 MiB 限额';
        case 'journey_image_limit_20_mib': return '本次 Journey 截图归档剩余额度不足（总限额 20 MiB）';
        case 'invalid_or_unsupported_image': return '截图无效或不是支持的 JPEG/PNG 图片';
        default: return reason;
    }
}

function validBlobPath(id: string) {
    return !!id && id !== '.' && id !== '..';
}

function pickImageSrc(item: EvidenceItem): string | null {
    // Never issue a media request to a URL supplied by an evidence item.
    if (item.blobSha256 && validBlobPath(item.blobSha256)) return `/api/evidence/blob/${encodeURIComponent(item.blobSha256)}?preview=true`;
    const meta = item.meta ?? {};
    const data = typeof meta.dataUrl === 'string' ? meta.dataUrl
        : typeof meta.base64 === 'string' ? `data:${nonEmptyString(meta.mime) ?? 'image/png'};base64,${meta.base64}` : '';
    return /^data:image\/(png|jpeg);base64,[A-Za-z0-9+/]+=*$/i.test(data) ? data : null;
}

function safeJsonStringify(v: unknown): string {
    try {
        return JSON.stringify(v, null, 2);
    } catch {
        return String(v);
    }
}

export default EvidenceBundleView;
