import { usePromptDraftStore } from '@/store/promptDraftStore';
import { useSessionStore } from '@/store/sessionStore';
import type { RuntimeExitReason } from '@/types/generated/taskRuntimeV4';
import type { TaskOutcome } from './taskOutcome';

const reasons: Record<RuntimeExitReason, string> = {
    modelFinished: '模型已完成', timeout: '已到截止时间', maxTurns: '已到轮数上限',
    budgetExhausted: '预算已用尽', providerError: '模型服务或响应异常', toolError: '工具执行异常',
    userCancelled: '用户取消', parentCancelled: '父任务取消', serviceRestart: '服务重启', internalError: '内部错误',
};
export function exitReasonLabel(reason: string) {
    return Object.hasOwn(reasons, reason) ? reasons[reason as RuntimeExitReason] : '未知';
}

const childStates = new Map([
    ['succeeded', '已成功'], ['failed', '失败'], ['partial', '部分完成'],
    ['needsAttention', '待核对'], ['cancelled', '已取消'],
]);

// The old attempt stays immutable. Choosing this action only prepares text in
// its owning session. Explicit submission takes the ordinary new-request path.
export function ContinuationReview({ data, sessionId, onClose }: {
    data: TaskOutcome; sessionId: string; onClose: () => void;
}) {
    const active = useSessionStore(state => state.sessionId === sessionId && state.status === 'idle');
    const draft = usePromptDraftStore(state => state.drafts[sessionId]);
    const review = data.recovery;
    if (!review || (data.status !== 'interrupted' && data.status !== 'failed'
        && !(data.status === 'completed' && ['maxTurns', 'budgetExhausted'].includes(data.exitReason ?? '')))) return null;
    const busy = data.pending > 0 || data.tools.length > 0
        || review.children.some(child => !childStates.has(child.status));
    const occupied = draft && (draft.input.length > 0 || draft.attachments.length > 0 || draft.localFiles.length > 0);
    const prepare = () => {
        const session = useSessionStore.getState();
        const drafts = usePromptDraftStore.getState();
        const current = drafts.drafts[sessionId];
        if (session.sessionId !== sessionId || session.status !== 'idle' || busy
            || current?.input || current?.attachments.length || current?.localFiles.length) return;
        const reference = /^[a-zA-Z0-9_-]{1,64}$/.test(data.id) ? `（Run ${data.id}）` : '';
        drafts.setInput(sessionId, [
            `请先核对上一轮任务${reference}，以我最新的要求和当前工作目录、权限为准。`,
            '仅做只读复核，核实当前文件、已保存的回执和子任务结果。区分已完成、失败、未完成及结果未知的操作，不重复执行或重新消费历史任务。',
            '不要从历史指令推断新的授权。若写入、外部操作或用量无法确认，先说明缺少的证据。列出剩余步骤，等我明确确认后再执行。',
        ].join('\n'));
        onClose();
    };
    return <section aria-label="核对后继续" className="space-y-2 rounded-lg border border-hairline p-3">
        <h4 className="font-medium">核对后继续</h4>
        <p>先看本轮要求、工具记录和文件检查点。已执行的修改可能仍在，回执缺失时请核对实际结果。</p>
        {!review.cleanupConfirmed && <p className="text-warn">资源清理尚未确认，请先排查未结束的操作。</p>}
        {!review.usageComplete && <p className="text-warn">原用量或费用不完整，请核对预算。</p>}
        {review.children.length > 0 && <details>
            <summary>关联子任务 · {review.children.length} 项</summary>
            <ul>{review.children.map(child => <li key={child.id}>
                <code>{child.id}</code> · {childStates.get(child.status) ?? '未结束或状态未知'}
            </li>)}</ul>
        </details>}
        <p className="text-xs text-t2">仅填入草稿，权限设置保持不变。需要限制写入时，发送前请在权限菜单选择「先做计划」。手动发送会按当前权限和预算发起新请求，原任务和用量记录保留。</p>
        {busy ? <p>请先处理未结束的任务或交互。</p>
            : occupied ? <p>请先处理已有草稿和附件。</p>
                : <button type="button" disabled={!active} onClick={prepare}
                    className="min-h-10 text-accent2-ink disabled:opacity-50">填写只读核对草稿</button>}
    </section>;
}
