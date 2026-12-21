import { act, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { bindSessionAndWait, dispatch, resetBoundSession } from '@/api/dispatch';
import { useTaskStore } from '@/store/taskStore';
import { useInboxStore } from '@/store/inboxStore';
import { runtimeEnvelope } from '@/test/runtimeEnvelope';
import type { RuntimeTaskSnapshot, TaskDependencySnapshot } from '@/types';
import { SidebarTabContent } from './Sidebar';

const send = vi.hoisted(() => vi.fn());
vi.mock('@/api/stompClient', () => ({ send, sendToServer: send }));

const parent: RuntimeTaskSnapshot = {
    id: 'parent', sessionId: 's', parentTaskId: null, rootTaskId: 'parent', currentRunId: 'p1',
    description: '父任务', taskType: 'agent', status: 'cancelled', reportedProgress: 0,
    cleanupStatus: 'confirmed', verificationStatus: 'notRequested', createdAt: '2026-01-01T00:00:00Z',
};
const child: RuntimeTaskSnapshot = {
    ...parent, id: 'child', parentTaskId: parent.id, currentRunId: 'c1', creatorRunId: 'p1',
    description: '子任务', status: 'succeeded',
};
const edge: TaskDependencySnapshot = {
    rootTaskId: 'parent', parentTaskId: 'parent', parentRunId: 'p1',
    parentStatus: 'cancelled', parentRunStatus: 'cancelled',
    childTaskId: 'child', childRunId: 'c1', childSessionId: 'child-session', childStatus: 'succeeded',
    creatorToolUseId: 'agent-call', lifecyclePolicy: 'attached', required: true,
    resultVersion: 2, resultStatus: 'complete', consumedResultVersion: 1, pendingInboxCount: 3,
};

async function restore(tasks: RuntimeTaskSnapshot[], dependencies: TaskDependencySnapshot[], sessionId = 's') {
    let bind!: { bindRequestId: string; bindingEpoch: number };
    const ready = bindSessionAndWait(sessionId, payload => { bind = payload; });
    dispatch({
        ...runtimeEnvelope(), type: 'session_restored', protocolVersion: 4, messages: [],
        bindRequestId: bind.bindRequestId, bindingEpoch: bind.bindingEpoch,
        metadata: { sessionId, model: 'm', permissionMode: 'DEFAULT', status: 'idle' },
        taskTree: tasks, taskDependencies: dependencies,
    });
    await expect(ready).resolves.toBe(true);
}

afterEach(() => {
    resetBoundSession();
    useTaskStore.getState().clearTasks();
    vi.clearAllMocks();
});

it('只读展示原运行的收件箱和最新结果消费凭证', async () => {
    await restore([child, parent], [edge]);
    expect(useTaskStore.getState().tasks.get('child')).toMatchObject({ status: 'completed', restoredDependency: edge });
    expect(useTaskStore.getState().tasks.get('parent')).toMatchObject({ status: 'cancelled' });
    expect(useInboxStore.getState().messages).toEqual([]);
    render(<SidebarTabContent activeTab="tasks" />);
    fireEvent.click(screen.getByRole('button', { name: '子任务' }));
    expect(screen.getByText(/依附父任务/)).toHaveTextContent('最新结果尚无消费凭证 · 原运行有 3 条待处理消息');

    await act(() => restore([parent, child], [{ ...edge, consumedResultVersion: 2, pendingInboxCount: 0 }]));
    expect(screen.getByText(/已有结果消费凭证/)).not.toHaveTextContent('待处理消息');
    await act(() => restore([parent, child], [{
        ...edge, lifecyclePolicy: 'detached', required: false, consumedResultVersion: null,
    }]));
    expect(screen.getByText(/独立任务/)).toHaveTextContent('最新结果尚无消费凭证');
    await act(() => restore([parent, child], [{
        ...edge, lifecyclePolicy: 'detached', required: false, resultVersion: null, resultStatus: null,
        consumedResultVersion: null, pendingInboxCount: 0,
    }]));
    expect(screen.getByText(/独立任务/)).toHaveTextContent('尚无结果');
    await act(() => restore([parent, child], []));
    expect(screen.queryByText(/恢复时/)).toBeNull();
    expect(send).not.toHaveBeenCalled();
});

it.each(['succeeded', 'needsAttention'] as const)('父任务接管后状态为 %s 时仍显示子任务消费凭证', async status => {
    const takenOver = { ...parent, currentRunId: 'p2', status };
    const receipt: TaskDependencySnapshot = {
        ...edge, parentTakeoverRunId: 'p2', parentStatus: status, parentRunStatus: 'interrupted',
        consumedResultVersion: edge.resultVersion, pendingInboxCount: 0,
    };
    await restore([takenOver, child], [receipt]);
    render(<SidebarTabContent activeTab="tasks" />);
    fireEvent.click(screen.getByRole('button', { name: '子任务' }));
    expect(screen.getByText(/已有结果消费凭证/)).toBeInTheDocument();

    await act(() => restore([takenOver, { ...child, creatorRunId: 'p2' }], [receipt]));
    expect(screen.queryByText(/已有结果消费凭证/)).toBeNull();
    await act(() => restore([{ ...takenOver, currentRunId: 'p3' }, child], [receipt]));
    expect(screen.queryByText(/已有结果消费凭证/)).toBeNull();
    expect(send).not.toHaveBeenCalled();
});

it('父子重试、其他会话或错误归属均不能继承旧依赖', async () => {
    for (const tasks of [
        [{ ...parent, currentRunId: 'p2' }, child],
        [parent, { ...child, currentRunId: 'c2' }],
        [parent, { ...child, creatorRunId: 'p2' }],
        [parent, { ...child, rootTaskId: 'other' }],
        [parent, { ...child, parentTaskId: 'other' }],
        [{ ...parent, sessionId: 'other' }, child],
    ]) {
        await restore(tasks, [edge]);
        expect(useTaskStore.getState().tasks.get('child')?.restoredDependency).toBeUndefined();
    }
    await restore([parent, child], [edge]);
    await restore([], [], 'other');
    expect(useTaskStore.getState().tasks.size).toBe(0);
    expect(send).not.toHaveBeenCalled();
});
