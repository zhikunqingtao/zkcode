import { act, fireEvent, render, screen, within } from '@testing-library/react';
import { beforeEach, expect, it, vi } from 'vitest';
import { useMessageStore } from '@/store/messageStore';
import { useTurnViewStore } from '@/store/turnViewStore';
import { useSessionStore } from '@/store/sessionStore';
import { useToolPresentationStore } from '@/store/toolPresentationStore';
import { buildTurns } from '@/store/selectors/turnProjection';
import { appendStreamDelta, flushStreamingBuffer } from '@/hooks/useStreamingText';
import TurnCard from '../TurnCard';
vi.mock('@/hooks/useTtsAvailability', () => ({ useTtsAvailability: () => false }));

function Conversation() {
    const state = useMessageStore();
    return <TurnCard turn={buildTurns(state.messages)[0]} sessionId="s" isRunActive
        streamingMessageId={state.streamingMessageId} streamingContent={state.streamingContent}
        thinkingContent={state.thinkingContent} activeToolCalls={state.activeToolCalls} />;
}
beforeEach(() => {
    useMessageStore.getState().clearMessages();
    useMessageStore.getState().addMessage({ type: 'user', uuid: 'u', timestamp: 1, content: [{ type: 'text', text: '完整用户指令' }] });
    useMessageStore.getState().addMessage({ type: 'system', uuid: 'b', timestamp: 2, content: '', subtype: 'task_boundary', metadata: { task_id: 'A', title: '任务 A', seq: 1 } });
    useMessageStore.getState().appendStreamDelta('');
});
it('does not mark a queued sibling as done before admission', () => {
    useTurnViewStore.setState({ density: 'balanced', expandOverrides: {} });
    const store = useMessageStore.getState();
    store.startToolCall('first', 'Read', {});
    store.startToolCall('next', 'Bash', {});
    store.updateToolCallInput('first', { file_path: 'a.ts' });
    render(<Conversation />);
    const queued = screen.getByTestId('tool-summary-row-next');
    expect(queued).toHaveTextContent('准备中');
    expect(within(queued).queryByLabelText('完成')).toBeNull();
    expect(screen.getByTestId('task-section-live-0-0')).toHaveTextContent('Read');
    act(() => store.completeToolCall('next', {
        isError: true, content: 'skipped', metadata: { executionStatus: 'cancelled',
            structuredResult: { effectState: 'NOT_STARTED', code: 'TOOL_NOT_STARTED' } },
    }));
    expect(queued).toHaveTextContent('未启动');
});
it('continues showing the unfinished parallel call when its sibling completes first', () => {
    useTurnViewStore.setState({ density: 'balanced', expandOverrides: {} });
    const store = useMessageStore.getState();
    store.startToolCall('first', 'Read', {});
    store.startToolCall('next', 'Grep', {});
    store.updateToolCallInput('first', {});
    store.updateToolCallInput('next', {});
    store.completeToolCall('next', { content: 'done', isError: false });
    render(<Conversation />);
    expect(screen.getByTestId('task-section-live-0-0')).toHaveTextContent('Read');
});
it('shows the original receipt and the note bound to its message after restoring detailed history', () => {
    useTurnViewStore.setState({ density: 'detailed', expandOverrides: {} });
    const store = useMessageStore.getState();
    const saved = useMessageStore.getState().messages.slice(0, 2);
    store.restoreSessionSnapshot([...saved, {
        type: 'assistant', timestamp: 3, uuid: 'msg', stopReason: 'tool_use',
        usage: { inputTokens: 1, outputTokens: 1, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 },
        content: [{ type: 'tool_use', toolName: 'Bash', toolUseId: 'same', input: {} }],
    }, { type: 'user', timestamp: 4, uuid: 'receipt', content: [{
        type: 'tool_result', toolUseId: 'same', content: 'skipped', isError: true,
        metadata: { executionStatus: 'cancelled', structuredResult: { effectState: 'NOT_STARTED', code: 'TOOL_NOT_STARTED' } },
    }] }], []);
    useSessionStore.setState({ sessionId: 's' });
    useToolPresentationStore.setState({ sessionId: 's', loaded: true, entries: {
        first: { toolUseId: 'same', assistantMessageId: 'msg', runId: 'r1', sequence: 1, text: '正确备注' },
        second: { toolUseId: 'same', assistantMessageId: 'other', runId: 'r2', sequence: 2, text: '其他备注' },
    } });
    const view = render(<Conversation />);
    fireEvent.click(screen.getByRole('button', { name: /Bash/ }));
    expect(screen.getByRole('complementary', { name: 'Hook 展示备注' })).toHaveTextContent('正确备注');
    expect(screen.queryByText('其他备注')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: /Result/ }));
    expect(screen.getByText('skipped')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /Bash/ })).toHaveTextContent('未启动');
    expect(screen.queryByText(/error/i)).toBeNull();
    view.unmount();
    useToolPresentationStore.getState().activate(null);
    useSessionStore.setState({ sessionId: null });
});
it.each(['compact', 'balanced', 'detailed'] as const)('%s follows density when tools appear and applies the same disclosure defaults to streaming and final answers', density => {
    useTurnViewStore.setState({ density, expandOverrides: {} });
    render(<Conversation />);
    act(() => { appendStreamDelta('检查文件'); flushStreamingBuffer(); });
    if (density === 'compact') {
        expect(screen.queryByText('检查文件')).not.toBeInTheDocument();
        expect(screen.getByRole('button', { name: /最终回复/ })).toHaveAttribute('aria-expanded', 'false');
    } else expect(screen.getByText('检查文件')).toBeInTheDocument();
    act(() => { useMessageStore.getState().startToolCall('read', 'Read', { file_path: '/example' }); });
    expect(screen.getByText('完整用户指令')).toBeInTheDocument();
    if (density === 'detailed') {
        expect(screen.getByText('检查文件')).toBeInTheDocument();
        act(() => { appendStreamDelta('，继续'); flushStreamingBuffer(); });
        expect(screen.getByText('检查文件，继续')).toBeInTheDocument();
    } else {
        expect(screen.queryByText('检查文件')).not.toBeInTheDocument();
    }
    act(() => {
        useMessageStore.getState().finalizeAssistantSegment();
        useMessageStore.getState().appendStreamDelta('完整最终回复');
    });
    if (density === 'compact') {
        expect(screen.queryByText('完整最终回复')).not.toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: /最终回复/ }));
    }
    expect(screen.getByText('完整最终回复')).toBeInTheDocument();
});
