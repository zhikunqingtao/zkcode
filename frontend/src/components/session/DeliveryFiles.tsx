import { useEffect, useState } from 'react';
import { useResponsive } from '@/hooks/useResponsive';
import type { Delivery } from './taskOutcome';

type Preview = { kind: 'text' | 'image' | 'pdf' | 'error'; value: string };

function FilePreview({ sessionId, path }: { sessionId: string; path: string }) {
    const [preview, setPreview] = useState<Preview | null>(null);
    useEffect(() => {
        const controller = new AbortController();
        const signal = controller.signal;
        let url: string | undefined;
        const timer = window.setTimeout(() => {
            controller.abort();
            setPreview({ kind: 'error', value: '读取超时，请关闭预览后重试。' });
        }, 15000);
        void (async () => {
            const response = await fetch(`/api/sessions/${encodeURIComponent(sessionId)}/files/preview?path=${encodeURIComponent(path)}`, {
                headers: { 'X-Session-Id': sessionId }, signal, cache: 'no-store',
            });
            if (!response.ok) {
                if (!signal.aborted) setPreview({ kind: 'error', value: ({
                    403: '此文件不在当前会话的授权目录内。', 404: '找不到此文件。',
                    413: '文件过大，请在本地查看。', 415: '此格式不支持在线预览，请复制路径在本地查看。',
                } as Record<number, string>)[response.status] ?? '未能读取当前文件。' });
                return;
            }
            const type = response.headers.get('content-type')?.split(';')[0] ?? '';
            if (['text/plain', 'text/markdown', 'application/json'].includes(type)) {
                const value = await response.text();
                if (!signal.aborted) setPreview({ kind: 'text', value });
                return;
            }
            if (!['image/jpeg', 'image/gif', 'image/webp', 'image/png', 'image/svg+xml', 'application/pdf'].includes(type)) {
                throw new Error('Unsupported preview');
            }
            const blob = await response.blob();
            if (signal.aborted) return;
            url = URL.createObjectURL(blob);
            setPreview({ kind: type === 'application/pdf' ? 'pdf' : 'image', value: url });
        })().catch(() => {
            if (!signal.aborted) setPreview({ kind: 'error', value: '未能预览，请在本地查看。' });
        }).finally(() => window.clearTimeout(timer));
        return () => {
            controller.abort();
            window.clearTimeout(timer);
            if (url) URL.revokeObjectURL(url);
        };
    }, [sessionId, path]);
    if (!preview) return <p>正在读取工作区文件…</p>;
    if (preview.kind === 'error') return <p role="alert">{preview.value}</p>;
    return <div className="space-y-1 py-2">
        <p className="text-xs text-t2">预览读取工作区当前内容，可能与交付时不同。</p>
        {preview.kind === 'text' && <pre className="max-h-72 overflow-auto whitespace-pre-wrap rounded bg-sunken2 p-2">{preview.value || '空文件'}</pre>}
        {preview.kind === 'image' && <img className="mx-auto max-h-80 max-w-full" alt={path} src={preview.value} />}
        {preview.kind === 'pdf' && <iframe className="h-80 w-full" title={path} src={preview.value} />}
    </div>;
}

function fileStatus(file: Delivery['files'][number]) {
    if (file.verified) return '内容一致';
    if (file.mismatchDetail === 'ARTIFACT_CONTENT_CHANGED') return '内容已变化';
    if (file.state === 'stale') return '未能复核';
    if (file.state === 'failed') return '校验失败';
    return '待核验';
}

function FileActions({ file, sessionId }: { file: Delivery['files'][number]; sessionId: string }) {
    const [feedback, setFeedback] = useState('');
    const [busy, setBusy] = useState(false);
    const { isDesktop } = useResponsive();
    const desktop = isDesktop && ['localhost', '127.0.0.1', '[::1]'].includes(window.location.hostname)
        && !/Android|Mobile|iPhone|iPad/i.test(navigator.userAgent);
    const copy = async () => {
        try {
            await navigator.clipboard.writeText(file.filePath);
            setFeedback('已复制路径');
        } catch {
            setFeedback('请手动选中上方路径复制。');
        }
    };
    const reveal = async () => {
        setBusy(true);
        setFeedback('');
        try {
            const response = await fetch(`/api/sessions/${encodeURIComponent(sessionId)}/files/reveal`, {
                method: 'POST', cache: 'no-store',
                headers: {
                    'Content-Type': 'application/json', 'X-Session-Id': sessionId,
                    'X-Zhikun-User-Gesture': 'reveal-file',
                },
                body: JSON.stringify({ path: file.filePath }),
            });
            if (response.status === 404) setFeedback('原路径已找不到文件，请刷新核对。');
            else if (response.status === 403) setFeedback('仅可在本机桌面定位当前会话的授权文件。');
            else if (response.ok && (await response.json()).revealed === true) setFeedback('已请求文件管理器显示文件。');
            else setFeedback('无法定位，请复制路径在本地查看。');
        } catch {
            setFeedback('未能确认定位结果，请复制路径在本地查看。');
        } finally {
            setBusy(false);
        }
    };
    const extension = file.relativePath.match(/\.([a-z\d]{1,16})$/i)?.[1]?.toUpperCase();
    return <div className="text-xs text-t2">
        <p className="break-all select-text">{file.filePath}</p>
        <p>{extension || '未知格式'} · 交付时大小 {file.fileSize === undefined ? '未知' : `${file.fileSize.toLocaleString()} B`}</p>
        <div className="flex flex-wrap gap-x-4">
            <button type="button" className="min-h-11 text-accent2-ink" onClick={copy}>复制路径</button>
            {desktop && <button type="button" className="min-h-11 text-accent2-ink" disabled={busy}
                onClick={reveal}>在文件夹中显示</button>}
        </div>
        {feedback && <p role="status">{feedback}</p>}
    </div>;
}

function unavailableStatus(state: string) {
    switch (state) {
        case 'deleted': return '已删除';
        case 'deletion_unconfirmed': return '删除状态待核验';
        case 'missing': return '原路径不存在，可能已移动或删除';
        default: return '无法读取或核对路径';
    }
}

export function DeliveryFiles({ delivery, sessionId }: { delivery: Delivery; sessionId: string }) {
    const [selected, setSelected] = useState<string | null>(null);
    return <>
        {delivery.stale && <p className="text-warnstrong dark:text-warn">部分文件已变化、不可读或超出复核范围。此处仅列出可查看的记录。</p>}
        {!delivery.files.length && <p className="text-t2">暂无可列出的交付文件。</p>}
        {delivery.unavailable?.map(file =>
            <p className="break-all text-t2" key={file.relativePath}>{file.relativePath} · {unavailableStatus(file.state)}</p>)}
        <ul className="divide-y divide-hairline">{delivery.files.map(file =>
            <li key={file.filePath}>
                <button type="button" aria-expanded={selected === file.filePath}
                    onClick={() => setSelected(path => path === file.filePath ? null : file.filePath)}
                    className="flex min-h-11 w-full items-center justify-between gap-2 text-left hover:bg-hover2">
                    <span className="min-w-0 break-all">{file.primary && <strong className="mr-2">主文件</strong>}{file.relativePath}</span>
                    <span className="shrink-0 text-xs text-t2">{fileStatus(file)} · {selected === file.filePath ? '收起' : '预览'}</span>
                </button>
                <FileActions file={file} sessionId={sessionId} />
                {selected === file.filePath && <FilePreview path={file.filePath} sessionId={sessionId} />}
            </li>)}</ul>
    </>;
}
