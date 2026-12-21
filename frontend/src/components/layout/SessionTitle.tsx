import { useState, type ReactNode } from 'react';
import { Copy, Info } from 'lucide-react';
import { Dialog } from '@/components/ui/Dialog';
import { SessionOutcome } from '@/components/session/SessionOutcome';

interface TitleProps {
    title: string;
    sessionId: string | null;
    connection?: string;
    showTask?: boolean;
    mobileStatus?: ReactNode;
}

export function SessionTitle({ title, sessionId, connection, showTask, mobileStatus }: TitleProps) {
    const [open, setOpen] = useState(false);
    const [copyState, setCopyState] = useState('');
    const close = () => setOpen(false);
    const trigger = {
        type: 'button' as const, title, 'aria-label': '查看会话详情', 'aria-haspopup': 'dialog' as const, 'aria-expanded': open,
        onClick: () => { setCopyState(''); setOpen(true); },
    };
    return <>
        {mobileStatus ? <button {...trigger} className="min-h-11 min-w-0 flex-1 rounded-[10px] text-left focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent2-ink">
            <span className="flex min-w-0 items-center gap-1.5 text-sm font-medium text-t1">
                <span className="truncate">{title}</span><Info size={14} className="shrink-0 text-t3" aria-hidden />
            </span>
            {mobileStatus}
        </button> : <button {...trigger} className="hidden md:grid grid-cols-[minmax(0,1fr)_auto] min-[1400px]:flex min-w-0 max-w-[280px] min-[1400px]:max-w-[380px] items-center gap-x-1.5 rounded-[10px] px-1 lg:px-2 py-1.5 text-left hover:bg-hover2 focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent2-ink">
            <span className="min-w-0 truncate text-sm font-medium text-t1">{title}</span>
            <span className="col-start-1 row-start-2 truncate text-xs xl:text-[13px] xl:shrink-0 text-t3">{connection}{sessionId && ` · ${sessionId.slice(0, 8)}`}</span>
            <Info size={14} className="col-start-2 row-start-1 row-span-2 shrink-0 text-t3" aria-hidden="true" />
        </button>}
        <Dialog open={open} onClose={close} title="会话详情" className="flex max-h-[90dvh] w-full max-w-xl flex-col">
            <div className="min-h-0 space-y-3 overflow-y-auto p-4">
                <p className="max-h-24 overflow-auto break-words text-sm text-t1">{title}</p>
                <div><div className="mb-2 text-[13px] text-t2">会话 ID</div><code className="block select-text break-all rounded-[10px] bg-sunken2 p-3 text-[13px] text-t1">{sessionId ?? '尚未创建会话'}</code></div>
                <div className="flex flex-wrap items-center gap-2">
                    {sessionId && <button type="button" className="inline-flex min-h-11 items-center gap-2 rounded-[10px] border border-hairline px-3 text-sm text-t1 hover:bg-hover2 focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent2-ink" onClick={async () => {
                        try { await navigator.clipboard.writeText(sessionId); setCopyState('已复制'); }
                        catch { setCopyState('复制失败，请选中上方 ID 手动复制'); }
                    }}><Copy size={18} />复制会话 ID</button>}
                    <p role="status" className="text-[13px] text-t2">{copyState}</p>
                </div>
                {showTask && sessionId && <SessionOutcome key={sessionId} sessionId={sessionId} onClose={close} />}
            </div>
        </Dialog>
    </>;
}
