import type { AnomalyEvent } from '@/types/apos';
import type { SwarmStateUpdatePayload } from '@/types';
import { useFeatureFlagStore } from '@/store/featureFlagStore';
import { useAnomalyStore } from '@/store/anomalyStore';
import { generateUUID } from '@/utils/uuid';

const rules = {
    loop_detection: '最近调用中连续至少 5 次使用相同工具和参数，请核对是否符合预期。',
    error_cascade: '最近最多 10 次调用中有至少 4 次失败，请检查任务进展。',
    stall_detection: '超过 90 秒未看到新进展，当前没有正在执行的工具或模型请求。',
} as const;

export class AnomalyDetectionEngine {
    // The server checks argument equality in the invocation ledger. A snapshot
    // never needs the input or its hash and is scoped to one physical attempt.
    applySnapshot(data: SwarmStateUpdatePayload, sessionId: string): void {
        const { flags } = useFeatureFlagStore.getState();
        const enabled = flags.APOS_ACTIVITY_STREAM && flags.APOS_AGENT_PIPELINE && flags.APOS_ANOMALY_ALERT;
        const store = useAnomalyStore.getState();
        const workers = data.workers;
        if (!workers || !sessionId || !data.swarmId) return;
        for (const previous of store.activeAnomalies) {
            if (previous.sessionId !== sessionId || previous.swarmId !== data.swarmId || !previous.runId) continue;
            const worker = workers[previous.workerId];
            if (!enabled || data.phase !== 'RUNNING' || worker?.status !== 'WORKING'
                || worker.runId !== previous.runId || worker.workerId !== previous.workerId
                || !Array.isArray(worker.anomalyRules) || !worker.anomalyRules.includes(previous.ruleId)) {
                store.resolveAnomaly(previous.id, 'auto_resolved');
            }
        }
        if (!enabled || data.phase !== 'RUNNING') return;
        for (const [id, worker] of Object.entries(workers)) {
            if (worker.workerId !== id || !worker.runId || worker.status !== 'WORKING'
                || !Array.isArray(worker.anomalyRules)) continue;
            for (const ruleId of Object.keys(rules) as AnomalyEvent['ruleId'][]) {
                if (!worker.anomalyRules.includes(ruleId) || store.activeAnomalies.some(a =>
                    a.sessionId === sessionId && a.swarmId === data.swarmId && a.workerId === id
                    && a.runId === worker.runId && a.ruleId === ruleId)) continue;
                store.addAnomaly({
                    id: generateUUID(), swarmId: data.swarmId, sessionId, runId: worker.runId,
                    workerId: id, workerName: id, ruleId, message: rules[ruleId],
                    severity: ruleId === 'error_cascade' ? 'error' : 'critical',
                    detectedAt: Date.now(), resolvedAt: null, resolution: null,
                });
            }
        }
    }
}

export const anomalyEngine = new AnomalyDetectionEngine();
