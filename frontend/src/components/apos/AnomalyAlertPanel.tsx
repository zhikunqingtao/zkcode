import { useEffect, useRef, useState } from 'react';
import { useAnomalyStore } from '@/store/anomalyStore';
import { useSessionStore } from '@/store/sessionStore';
import type { AnomalyEvent } from '@/types/apos';

const ruleNames = {
    loop_detection: '重复操作',
    stall_detection: '进度停滞',
    error_cascade: '连续失败',
};

function validId(value: unknown): value is string {
    return typeof value === 'string' && /^[a-zA-Z0-9_-]{1,128}$/.test(value);
}

function hasTarget(event: AnomalyEvent) {
    // Team names follow the server's name_valid. Reject dot segments and escapes
    // before constructing a URL, even if the event came from a restored session.
    return validId(event.swarmId) && event.swarmId.length <= 64
        && validId(event.workerId) && validId(event.runId);
}

function isCurrent(event: AnomalyEvent) {
    return useSessionStore.getState().sessionId === event.sessionId
        && useAnomalyStore.getState().activeAnomalies.find(item => item.id === event.id) === event;
}

type Outcome = { accepted: boolean; message: string };

async function readOutcome(response: Response, event: AnomalyEvent): Promise<Outcome> {
    const rejected = (message: string) => ({ accepted: false, message });
    const receipt = await response.json().catch(() => null);
    if (response.status !== 200) {
        if (response.status === 503 && receipt?.code === 'TASK_CANCELLATION_PERSISTENCE_PENDING') {
            return rejected('中止状态尚未保存，可能已发出停止信号。请核对任务状态，避免重复提交。');
        }
        if (response.status === 503 && receipt?.code === 'WORKER_ABORT_AUDIT_UNCONFIRMED') {
            return rejected('中止审计未确认。请核对任务状态，避免重复提交。');
        }
        if (response.status === 403) return rejected('当前会话无权中止此 Worker。');
        if (response.status === 404) return rejected('团队或关联的 Worker 不存在。');
        if (response.status === 409) return rejected('任务运行状态已变化，请核对最新进度。');
        return rejected(`未能确认中止请求（HTTP ${response.status}）。请核对任务状态。`);
    }
    if (!receipt || receipt.sessionId !== event.sessionId || receipt.swarmId !== event.swarmId
        || receipt.workerId !== event.workerId || receipt.runId !== event.runId) {
        return rejected('中止回执缺失或与本次任务不匹配，请核对任务状态。');
    }
    if (receipt.cancelRequested !== true || !['cancelling', 'cancelled'].includes(receipt.status)) {
        return rejected('服务端未确认受理本次中止请求，请核对最新任务状态。');
    }
    if (receipt.auditRecorded !== true) return rejected('中止审计未确认。请核对任务状态，避免重复提交。');
    if (!['pending', 'confirmed', 'notRequired'].includes(receipt.cleanupStatus)) {
        return rejected('已受理中止请求，但资源清理未确认。请核对任务状态，避免重复提交。');
    }
    return {
        accepted: true,
        message: receipt.status === 'cancelled' && receipt.cleanupStatus !== 'pending'
            ? '已中止。'
            : '已受理中止请求，请在任务中查看最终状态和资源清理进度。',
    };
}

export function AnomalyAlertPanel() {
    const sessionId = useSessionStore(state => state.sessionId);
    const active = useAnomalyStore(state => state.activeAnomalies);
    const alerts = validId(sessionId) ? active.filter(event => event.sessionId === sessionId) : [];
    return (
        <section className="p-4">
            <div className="flex items-center gap-2 mb-3">
                <h2 className="text-t1 text-lg font-semibold">异常告警</h2>
                {alerts.length > 0 && <span className="px-2 py-0.5 text-[13px] rounded-full bg-err text-white">{alerts.length}</span>}
            </div>
            {validId(sessionId) ? <SessionAlerts key={sessionId} sessionId={sessionId} alerts={alerts} /> : (
                <p className="text-sm text-t2">请先选择会话，再查看告警或中止任务。</p>
            )}
        </section>
    );
}

function SessionAlerts({ sessionId, alerts }: { sessionId: string; alerts: AnomalyEvent[] }) {
    const resolve = useAnomalyStore(state => state.resolveAnomaly);
    const requests = useRef(new Map<string, AbortController>());
    const [pending, setPending] = useState(new Set<string>());
    const [errors, setErrors] = useState(new Map<AnomalyEvent, string>());
    const [notice, setNotice] = useState('');

    useEffect(() => {
        const current = requests.current;
        return () => {
            // Stop waiting for the former session. A dispatched POST may still take effect.
            current.forEach(controller => controller.abort());
            current.clear();
        };
    }, []);

    async function abortWorker(event: AnomalyEvent) {
        if (!hasTarget(event) || !isCurrent(event) || requests.current.has(event.workerId)) return;
        const { swarmId, workerId, runId } = event;
        const controller = new AbortController();
        requests.current.set(workerId, controller);
        setPending(new Set(requests.current.keys()));
        setNotice('');
        setErrors(previous => {
            const next = new Map(previous);
            next.delete(event);
            return next;
        });
        const timeout = setTimeout(() => controller.abort(), 15_000);
        let outcome: Outcome;
        try {
            const response = await fetch(`/api/swarm/${encodeURIComponent(swarmId)}/worker/${encodeURIComponent(workerId)}/abort`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json', 'X-Session-Id': sessionId },
                body: JSON.stringify({ sessionId, runId, reason: 'user_abort', triggeredBy: 'anomaly_alert' }),
                signal: controller.signal,
                redirect: 'error',
            });
            outcome = await readOutcome(response, event);
        } catch {
            outcome = { accepted: false, message: '连接中断或超时，中止结果未知。请先核对任务状态。' };
        } finally {
            clearTimeout(timeout);
        }
        if (!requests.current.delete(workerId)) return;
        setPending(new Set(requests.current.keys()));
        if (!isCurrent(event)) return;
        if (outcome.accepted) {
            resolve(event.id, 'abort');
            setNotice(`${event.workerName} · ${outcome.message}`);
        } else {
            setErrors(previous => new Map(previous).set(event, outcome.message));
        }
    }

    return (
        <div className="space-y-3">
            {notice && <p role="status" className="text-sm text-t1">{notice}</p>}
            {alerts.length === 0 && <p className="text-sm text-t2">当前会话暂无告警</p>}
            {alerts.map(event => {
                const busy = pending.has(event.workerId);
                const critical = event.severity === 'critical';
                const target = hasTarget(event);
                return (
                    <div key={event.id} className={`rounded-[10px] border p-4 ${critical ? 'bg-errsoft border-err' : 'bg-warnsoft border-warn'}`}>
                        <div className={`text-sm font-semibold mb-2 ${critical ? 'text-err' : 'text-warn'}`}>
                            {event.workerName} · {ruleNames[event.ruleId]}（{critical ? '严重' : '错误'}）
                        </div>
                        {target && <p className="text-xs text-t2 break-all mb-2">团队 {event.swarmId} · Worker {event.workerId}</p>}
                        <p className="text-sm text-t1 mb-3">{event.message}</p>
                        {!target && <p className="text-sm text-t2 mb-2">无法核实团队、Worker 或运行标识，已禁用中止。</p>}
                        {errors.has(event) && <p role="alert" className="text-sm text-err mb-2">{errors.get(event)}</p>}
                        <div className="flex gap-2">
                            <button type="button" onClick={() => void abortWorker(event)} disabled={!target || busy}
                                className="panel-control px-3 py-1.5 text-[13px] font-medium rounded-md bg-errstrong text-white disabled:opacity-50 disabled:cursor-not-allowed">
                                {busy ? '正在请求中止…' : '中止 Worker'}
                            </button>
                            <button type="button" disabled={busy}
                                onClick={() => { if (isCurrent(event)) resolve(event.id, 'dismiss'); }}
                                className="panel-control px-3 py-1.5 text-[13px] font-medium rounded-md bg-sunken2 text-t1 disabled:opacity-50">
                                忽略
                            </button>
                        </div>
                    </div>
                );
            })}
        </div>
    );
}
