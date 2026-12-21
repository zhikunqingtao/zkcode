import { useEffect, useState } from 'react';
import { ListFilter, RefreshCw } from 'lucide-react';
import { Dialog } from '@/components/ui/Dialog';

interface Task {
    sessionId: string;
    title: string;
    folderName: string;
    status: string;
    updatedAt: string;
    hint: string;
}

interface TaskGroup { status: string; label: string; tasks: Task[] }

async function findTasks(query: string, signal: AbortSignal): Promise<TaskGroup[]> {
    // Global navigation is available before a session is selected. Binding still
    // goes through the regular authorized session activation flow on selection.
    const params = query ? `?${new URLSearchParams({ query })}` : '';
    const response = await fetch(`/api/workbench/tasks${params}`, { signal, cache: 'no-store' });
    if (!response.ok) throw new Error('未能读取任务');
    const data = await response.json();
    if (!Array.isArray(data?.groups) || data.groups.some((group: TaskGroup) =>
        typeof group?.status !== 'string' || typeof group.label !== 'string' || !Array.isArray(group.tasks)
        || group.tasks.some(task => typeof task?.sessionId !== 'string' || !task.sessionId
            || task.status !== group.status || typeof task.title !== 'string' || typeof task.folderName !== 'string'
            || typeof task.hint !== 'string' || typeof task.updatedAt !== 'string'))) throw new Error('无效的任务列表');
    return data.groups;
}

interface Props {
    sessionId: string | null;
    onSelect: (id: string) => Promise<boolean>;
}

function Finder({ sessionId, onSelect, close }: Props & { close: () => void }) {
    const [query, setQuery] = useState('');
    const [filter, setFilter] = useState('');
    const [refresh, setRefresh] = useState(0);
    const [groups, setGroups] = useState<TaskGroup[] | null>(null);
    const [error, setError] = useState(false);
    const [activating, setActivating] = useState<string | null>(null);
    const [failed, setFailed] = useState(false);
    const term = query.trim();

    useEffect(() => {
        const controller = new AbortController();
        const { signal } = controller;
        setGroups(null);
        setError(false);
        const deadline = window.setTimeout(() => {
            controller.abort();
            setError(true);
        }, 20000);
        const debounce = window.setTimeout(() => {
            void findTasks(term, signal).then(response => {
                if (!signal.aborted) setGroups(response);
            }).catch(() => {
                if (!signal.aborted) setError(true);
            }).finally(() => window.clearTimeout(deadline));
        }, term ? 250 : 0);
        return () => {
            window.clearTimeout(deadline);
            window.clearTimeout(debounce);
            controller.abort();
        };
    }, [term, refresh]);

    const select = async (id: string) => {
        setActivating(id);
        setFailed(false);
        try {
            if (await onSelect(id)) close();
            else setFailed(true);
        } catch {
            setFailed(true);
        } finally {
            setActivating(null);
        }
    };

    const visible = groups?.filter(group => group.tasks.length && (!filter || filter === group.status));
    return <div className="flex min-h-0 flex-col gap-2 p-4 text-sm text-t1">
        <div className="flex items-center gap-2">
            <input type="search" className="min-h-11 min-w-0 flex-1 rounded-xl border border-hairline bg-sunken2 px-3"
                aria-label="搜索任务" placeholder="搜索标题、工作目录或要求" value={query}
                onChange={event => setQuery(event.target.value)} />
            <button type="button" aria-label="刷新任务状态" onClick={() => setRefresh(value => value + 1)}
                className="inline-flex min-h-11 min-w-11 items-center justify-center rounded-xl hover:bg-hover2">
                <RefreshCw size={16} aria-hidden />
            </button>
        </div>
        <p className="text-xs text-t2">按最近 500 个会话的最新任务归类。可查看的结果也包括失败和中断记录。</p>
        {error ? <p role="alert" className="text-err">读取失败，请刷新任务状态。</p> : !groups
            ? <p role="status">正在查询任务…</p>
            : <>
                <div className="flex flex-wrap gap-x-1">
                    {[{ status: '', label: '全部' }, ...groups].map(({ status, label }) =>
                        <button key={status} type="button" aria-pressed={filter === status}
                            onClick={() => setFilter(status)}
                            className="min-h-11 rounded-lg px-2 text-t2 hover:bg-hover2 aria-pressed:bg-accent2-soft aria-pressed:text-accent2-ink">
                            {label}
                        </button>)}
                </div>
                {failed && <p role="alert" className="text-err">未能切换会话，请重试。</p>}
                <div className="min-h-0 space-y-3 overflow-y-auto">
                    {!visible?.length && <p className="text-t2">未找到相符的任务。</p>}
                    {visible?.map(group => <section key={group.status} aria-label={group.label}>
                        <h3 className="font-medium">{group.label} · {group.tasks.length}</h3>
                        <ul className="divide-y divide-hairline">{group.tasks.map(task =>
                            <li key={task.sessionId}>
                                <button type="button" aria-current={sessionId === task.sessionId ? 'true' : undefined}
                                    className="w-full rounded-lg p-2 text-left hover:bg-hover2 aria-current:bg-accent2-soft disabled:opacity-60"
                                    onClick={() => void select(task.sessionId)} disabled={activating != null}>
                                    <span className="block truncate font-medium" title={task.title}>{task.title || '未命名任务'}</span>
                                    <span className="flex flex-wrap justify-between gap-1 text-xs text-t2">
                                        <span className="min-w-0 truncate">{task.folderName} · {task.sessionId.slice(0, 8)}</span>
                                        <span>{activating === task.sessionId ? '正在切换…' : task.hint}</span>
                                    </span>
                                </button>
                            </li>)}</ul>
                    </section>)}
                </div>
            </>}
    </div>;
}

export function SessionTaskFinder(props: Props) {
    const [open, setOpen] = useState(false);
    const close = () => setOpen(false);
    return <>
        <button type="button" title="按任务状态查找" aria-label="按任务状态查找" aria-haspopup="dialog" aria-expanded={open}
            className="inline-flex min-w-10 shrink-0 items-center justify-center rounded-xl border border-hairline text-t2 hover:bg-hover2 max-md:min-h-11 max-md:min-w-11"
            onClick={() => setOpen(true)}>
            <ListFilter size={18} aria-hidden />
        </button>
        <Dialog open={open} onClose={close} title="按任务状态查找" className="flex max-h-[90dvh] max-w-xl flex-col">
            <Finder {...props} close={close} />
        </Dialog>
    </>;
}
