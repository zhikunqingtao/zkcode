import { beforeEach, expect, it, vi } from 'vitest';
import { useAnomalyStore } from '@/store/anomalyStore';
import { useFeatureFlagStore } from '@/store/featureFlagStore';
import type { SwarmStateUpdatePayload, WorkerSnapshot } from '@/types';
import { anomalyEngine } from './AnomalyDetectionEngine';

vi.mock('@/services/NotificationService', () => ({ notificationService: { send: vi.fn() } }));

const state = useAnomalyStore.getState;
function snapshot(runId: string, anomalyRules: WorkerSnapshot['anomalyRules']): SwarmStateUpdatePayload {
    return {
        type: 'swarm_state_update', swarmId: 'group', phase: 'RUNNING',
        activeWorkers: 1, totalWorkers: 1, completedTasks: 0, totalTasks: 1,
        workers: { worker: { workerId: 'worker', runId, status: 'WORKING',
            currentTask: 'do not forward', toolCallCount: 10, tokenConsumed: 8, anomalyRules } },
    };
}

beforeEach(() => {
    useAnomalyStore.setState({ activeAnomalies: [], resolvedHistory: [], cooldownMap: new Map() });
    useFeatureFlagStore.getState().resetToDefaults();
});

it('deduplicates snapshots, resolves only the owning session and separates attempts', () => {
    const data = snapshot('run-a', ['loop_detection', 'error_cascade']);
    anomalyEngine.applySnapshot(data, 'one');
    useAnomalyStore.setState({ cooldownMap: new Map() });
    anomalyEngine.applySnapshot(data, 'one');
    expect(state().activeAnomalies).toHaveLength(2);
    expect(JSON.stringify(state().activeAnomalies)).not.toContain('do not forward');
    anomalyEngine.applySnapshot(snapshot('run-a', []), 'other-session');
    expect(state().activeAnomalies).toHaveLength(2);
    anomalyEngine.applySnapshot(snapshot('run-b', ['loop_detection']), 'one');
    expect(state().activeAnomalies).toMatchObject([{ runId: 'run-b', sessionId: 'one', workerId: 'worker' }]);
    expect(state().resolvedHistory).toHaveLength(2);
    anomalyEngine.applySnapshot({ ...data, phase: 'TERMINATED' }, 'one');
    expect(state().activeAnomalies).toEqual([]);
});

it('ignores unknown rules, a mismatched worker, a missing run and disabled alerts', () => {
    anomalyEngine.applySnapshot(snapshot('r', ['unknown'] as unknown as WorkerSnapshot['anomalyRules']), 'one');
    const data = snapshot('r', ['stall_detection']);
    data.workers.worker.workerId = 'other';
    anomalyEngine.applySnapshot(data, 'one');
    anomalyEngine.applySnapshot(snapshot('', ['stall_detection']), 'one');
    useFeatureFlagStore.getState().setFlag('APOS_ANOMALY_ALERT', false);
    anomalyEngine.applySnapshot(snapshot('r', ['stall_detection']), 'one');
    expect(state().activeAnomalies).toEqual([]);
});
