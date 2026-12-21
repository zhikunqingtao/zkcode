import { useMcpStore } from '@/store/mcpStore';

/** MCP calls carry the original server/tool names; published names can be
 * sanitized. Match the actual run and tool-use pair, never labels alone. */
export function McpToolProgressIndicator({ runId, toolUseId }: { runId: string; toolUseId: string }) {
    const call = useMcpStore(state => {
        for (const item of state.inflightMcpCalls.values()) {
            if (item.runId === runId && item.toolUseId === toolUseId) return item;
        }
    });
    if (!call) return null;
    const percent = Number.isFinite(call.total) && call.total > 0 && Number.isFinite(call.progress)
        ? Math.max(0, Math.min(100, Math.round(call.progress / call.total * 100)))
        : undefined;

    return (
        <div className="min-w-0 rounded-md bg-surface2 p-2 text-[13px] text-t2">
            <div className="flex justify-between gap-2">
                <span>MCP 调用进度</span>
                <span className="shrink-0 tabular-nums">{percent === undefined ? '执行中…' : `${percent}%`}</span>
            </div>
            <progress aria-label="MCP 调用进度" className="block h-1.5 w-full" value={percent} max={100} />
        </div>
    );
}
