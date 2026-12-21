import { useCallback, useEffect, useRef, useState } from 'react';
import { useSessionStore } from '@/store/sessionStore';
import { isMergeSource } from '@/store/sessionMergeStore';

type Row = { name: string; description: string; enabled: boolean };

function sharedWorkspaceStatus(status: string, tools: Row[]) {
    if (!status) return '共享写入状态未确认';
    if (status.startsWith('ZK_')) return `共享写入未启用，服务端开关 ${status} 已关闭`;
    if (status !== 'READY') return `共享写入暂不可用，运行环境未就绪（${status}）`;
    const enabled = (name: string) => tools.some(row => row.name === name && row.enabled);
    if (!enabled('Agent')) return '共享写入不可用，当前会话未启用 Agent';
    const writers = ['Edit', 'Write'].filter(enabled);
    return writers.length
        ? `共享写入可用（${writers.join('、')}）。子代理默认只读，须通过 writePaths 指定 1–32 个相对文件路径，每次写入仍需授权。此模式不能执行命令。`
        : '共享写入不可用，当前会话未启用 Edit 或 Write';
}

function validRow(row: Partial<Row> | null): row is Row {
    return !!row && typeof row.name === 'string' && !!row.name && typeof row.description === 'string'
        && typeof row.enabled === 'boolean';
}

export function SessionToolControls({ sessionId }: { sessionId: string }) {
    const [open, setOpen] = useState(false);
    return <details onToggle={event => setOpen(event.currentTarget.open)}>
        <summary className="cursor-pointer font-medium text-t1">会话工具开关</summary>
        <p className="mt-2 text-xs">禁用后，新任务及其子任务不能使用该工具。重新启用仍需满足权限与任务限制。后端重启后恢复默认。</p>
        {open && <ToolList key={sessionId} sessionId={sessionId} />}
    </details>;
}

function ToolList({ sessionId }: { sessionId: string }) {
    const [tools, setTools] = useState<Row[]>([]);
    const [sharedWorkspace, setSharedWorkspace] = useState('');
    const [query, setQuery] = useState('');
    const [busy, setBusy] = useState(true);
    const [error, setError] = useState('');
    const request = useRef<AbortController | null>(null);

    const sync = useCallback(async (row?: Row) => {
        if (sessionId !== useSessionStore.getState().sessionId || (row && isMergeSource(sessionId))) return;
        request.current?.abort();
        const controller = new AbortController();
        request.current = controller;
        const active = () => request.current === controller && sessionId === useSessionStore.getState().sessionId;
        const timeout = setTimeout(() => controller.abort(), 15000);
        const headers = { 'X-Session-Id': sessionId };
        const options = { signal: controller.signal, redirect: 'error' as const };
        setBusy(true);
        setError('');
        try {
            if (row) {
                const enabled = !row.enabled;
                const response = await fetch(`/api/tools/${encodeURIComponent(row.name)}`, {
                    ...options, method: 'PATCH', headers: { ...headers, 'Content-Type': 'application/json' },
                    body: JSON.stringify({ sessionId, enabled }),
                });
                if (!response.ok) throw new Error();
                const data = await response.json();
                if (!active()) return;
                if (data?.tool !== row.name || data.enabled !== enabled) throw new Error();
            }
            const list = await fetch(`/api/tools?${new URLSearchParams({ sessionId })}`, {
                ...options, headers, cache: 'no-store',
            });
            if (!list.ok) throw new Error();
            const { tools: rows, sharedWorkspace: status } = await list.json();
            if (!Array.isArray(rows) || !rows.every(validRow)
                || (row && !rows.some(item => item.name === row.name && item.enabled !== row.enabled))) throw new Error();
            if (active()) {
                setTools(rows);
                setSharedWorkspace(typeof status === 'string' ? status : '');
            }
        } catch {
            if (active()) {
                setTools([]);
                setError(row ? '开关结果未确认，请刷新核对。' : '未能读取会话工具，请刷新。');
            }
        } finally {
            clearTimeout(timeout);
            if (active()) setBusy(false);
        }
    }, [sessionId]);
    useEffect(() => {
        void sync();
        return () => {
            request.current?.abort();
            request.current = null;
        };
    }, [sync]);
    const term = query.trim().toLowerCase();
    const matches = tools.filter(tool => tool.name.toLowerCase().includes(term) || tool.description.toLowerCase().includes(term));
    return <div className="mt-2 space-y-2">
        <div className="flex items-center gap-2">
            <input aria-label="搜索会话工具" placeholder="工具名称或说明" value={query} onChange={event => setQuery(event.target.value)}
                className="panel-control min-w-0 flex-1 rounded bg-sunken2 p-2 text-t1" />
            <button type="button" disabled={busy} onClick={() => void sync()} className="panel-control underline">刷新工具</button>
        </div>
        {error ? <p role="alert" className="text-err">{error}</p> : <>
            <p role="status">{busy ? '正在核对工具开关…' : `已禁用 ${tools.filter(tool => !tool.enabled).length} 项，共 ${tools.length} 项`}</p>
            {!busy && <p className="text-xs break-words">{sharedWorkspaceStatus(sharedWorkspace, tools)}</p>}
            <div className="max-h-60 overflow-auto">
                {matches.map(tool => <label key={tool.name} className="flex items-start gap-2 py-2">
                    <input type="checkbox" checked={tool.enabled} aria-label={`允许使用 ${tool.name}`} disabled={busy || isMergeSource(sessionId)}
                        onChange={() => void sync(tool)} />
                    <span className="min-w-0 break-words text-t1">{tool.name}
                        <span className="block line-clamp-2 text-xs text-t2">{tool.description}</span>
                    </span>
                </label>)}
                {!busy && !matches.length && <p>没有匹配的工具</p>}
            </div>
        </>}
    </div>;
}
