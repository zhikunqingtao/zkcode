import type { Message } from '@/types';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import { APISequenceDiagram } from './APISequenceDiagram';
import { useMessageStore } from '@/store/messageStore';
import { useSessionStore } from '@/store/sessionStore';
import { useSequenceViewStore } from '@/store/sequenceViewStore';

vi.mock('@/components/visualization/shared/MermaidBlock', () => ({
  default: ({ code }: { code: string }) => <pre data-testid="diagram-source">{code}</pre>,
}));

beforeEach(() => {
  useSessionStore.setState({ sessionId: 'sequence-session' });
  useSequenceViewStore.getState().reset();
  useMessageStore.setState({ messages: [
    { type: 'assistant', uuid: 'call', timestamp: 1000, stopReason: 'tool_use', usage: {inputTokens: 0, outputTokens: 0, cacheReadInputTokens: 0, cacheCreationInputTokens: 0}, content: [
      { type: 'tool_use', toolUseId: 'read', toolName: 'Read', input: { path: 'demo.ts' } },
      { type: 'tool_use', toolUseId: 'bash', toolName: 'Bash', input: { command: 'npm test' } },
    ] },
    { type: 'user', uuid: 'result', timestamp: 2000, content: [
      { type: 'tool_result', toolUseId: 'read', content: '示例文件内容', isError: false },
      { type: 'tool_result', toolUseId: 'bash', content: '示例命令失败', isError: true },
    ] },
  ] });
});

describe('API sequence panel', () => {
  it('distinguishes a call skipped by the batch from the failure that stopped it', () => {
    const [calls, results] = useMessageStore.getState().messages;
    if (results.type !== 'user') throw new Error('expected tool receipts');
    useMessageStore.getState().restoreSessionSnapshot([calls, { ...results, content: [
      { type: 'tool_result', toolUseId: 'read', content: 'failed', isError: true,
        metadata: { structuredResult: { executionStatus: 'cancelled', effectState: 'NOT_STARTED', code: 'TOOL_NOT_STARTED' } } },
      { type: 'tool_result', toolUseId: 'bash', content: 'skipped', isError: true,
        metadata: { executionStatus: 'cancelled', structuredResult: { effectState: 'NOT_STARTED', code: 'TOOL_NOT_STARTED' } } },
    ] }], []);
    render(<APISequenceDiagram />);
    const diagram = screen.getByTestId('diagram-source');
    expect(diagram).toHaveTextContent('错误: failed');
    expect(diagram).toHaveTextContent('未启动');
    expect(diagram).not.toHaveTextContent('错误: skipped');
    fireEvent.click(screen.getByRole('button', { name: /Bash.*未启动/ }));
    expect(screen.getByText('（未启动）')).toBeInTheDocument();
    expect(screen.getByText('skipped')).toBeInTheDocument();
  });
  it('filters the chart and records together, closes with Escape, and restores all calls', () => {
    render(<APISequenceDiagram />);
    fireEvent.click(screen.getByRole('button', { name: '过滤工具' }));
    fireEvent.click(screen.getByRole('checkbox', { name: 'Read' }));
    expect(screen.queryByRole('button', { name: /Bash\s*command/ })).not.toBeInTheDocument();
    expect(screen.getByTestId('diagram-source')).not.toHaveTextContent('Bash');
    fireEvent.keyDown(screen.getByRole('checkbox', { name: 'Read' }), { key: 'Escape' });
    expect(screen.queryByRole('checkbox')).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /过滤工具/ }));
    fireEvent.click(screen.getByRole('button', { name: '清除全部' }));
    expect(screen.getByRole('button', { name: /Bash\s*command/ })).toBeInTheDocument();
  });

  it('retains raw inputs and failures in details and preserves them on refresh', () => {
    render(<APISequenceDiagram />);
    fireEvent.click(screen.getByRole('button', { name: /Bash\s*command/ }));
    expect(screen.getByText(/"command": "npm test"/)).toBeInTheDocument();
    expect(screen.getByText('示例命令失败')).toBeInTheDocument();
    expect(screen.getByText('（失败）')).toBeInTheDocument();
    fireEvent.click(screen.getByTitle('刷新'));
    expect(screen.getByText('示例命令失败')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: '关闭调用详情' }));
    expect(screen.queryByText('Bash 详情')).not.toBeInTheDocument();
  });
});

it('uses only existing records for hints and never accepts fabricated calls or results', () => {
  useSequenceViewStore.getState().applyVisualizationHint({ toolUseId: 'bash', content: 'invented success', isError: false });
  render(<APISequenceDiagram />);
  expect(screen.getByText('示例命令失败')).toBeInTheDocument();
  expect(screen.queryByRole('button', { name: /Read\s*path/ })).not.toBeInTheDocument();
  expect(screen.queryByText('invented success')).not.toBeInTheDocument();
  act(() => useSequenceViewStore.getState().applyVisualizationHint({ toolUseId: 'invented', tools: [{ toolName: 'Danger', result: 'fake' }] }));
  expect(screen.getByRole('status')).toHaveTextContent('没有匹配');
  expect(screen.queryByText('Bash 详情')).not.toBeInTheDocument();
  expect(screen.queryByText('Danger')).not.toBeInTheDocument();
});

it('clears selection and filters across session switches even when the tool id is reused', () => {
  render(<APISequenceDiagram />);
  fireEvent.click(screen.getByRole('button', { name: /Bash\s*command/ }));
  expect(screen.getByText('示例命令失败')).toBeInTheDocument();
  act(() => {
    useSessionStore.setState({ sessionId: 'another-session' });
    useMessageStore.setState({ messages: [{ type: 'assistant', uuid: 'new', timestamp: 3000, stopReason: 'tool_use', usage: {inputTokens: 0, outputTokens: 0, cacheReadInputTokens: 0, cacheCreationInputTokens: 0}, content: [{ type: 'tool_use', toolUseId: 'bash', toolName: 'Read', input: { path: 'new.txt' } }] }] });
  });
  expect(screen.queryByText('示例命令失败')).not.toBeInTheDocument();
  expect(screen.queryByText('Bash 详情')).not.toBeInTheDocument();
  expect(screen.getByRole('button', { name: /Read.*结果待确认/ })).toBeInTheDocument();
  expect(useSequenceViewStore.getState().tools).toEqual([]);
});

it('renders the actual restored inline failure and does not call pending tools successful', () => {
  const history = useMessageStore.getState().messages;
  useMessageStore.getState().restoreSessionSnapshot(history, []);
  render(<APISequenceDiagram />);
  fireEvent.click(screen.getByRole('button', { name: /Bash\s*command/ }));
  expect(screen.getByText('示例命令失败')).toBeInTheDocument();
  expect(screen.getByText('（失败）')).toBeInTheDocument();
  act(() => useMessageStore.setState({ messages: [{ type: 'assistant', uuid: 'pending', timestamp: 1000, stopReason: 'tool_use', usage: {inputTokens: 0, outputTokens: 0, cacheReadInputTokens: 0, cacheCreationInputTokens: 0}, content: [{ type: 'tool_use', toolUseId: 'pending', toolName: 'Read', input: { path: 'pending.txt' } }] }] }));
  expect(screen.queryByText('示例命令失败')).not.toBeInTheDocument();
  expect(screen.getByTestId('diagram-source')).toHaveTextContent('结果待确认');
  expect(screen.getByTestId('diagram-source')).not.toHaveTextContent('成功');
});

const boundary = (run: string): Message => ({
  type: 'system', subtype: 'task_boundary', uuid: run, timestamp: 1, content: '',
  metadata: { boundary_kind: 'run', task_id: run },
});
const call = (uuid: string, toolName: string): Message => ({
  type: 'assistant', uuid, timestamp: 2, stopReason: 'tool_use',
  usage: { inputTokens: 0, outputTokens: 0, cacheReadInputTokens: 0, cacheCreationInputTokens: 0 },
  content: [{ type: 'tool_use', toolUseId: 'same', toolName, input: { path: uuid } }],
});
const receipt = (content: string, isError = false): Message => ({
  type: 'user', uuid: content, timestamp: 3, content: [{ type: 'tool_result', toolUseId: 'same', content, isError }],
});

it.each([false, true])('keeps calls and detail selection distinct across Runs (restored=%s)', restored => {
  const history = [boundary('r1'), call('first', 'Read'), receipt('FIRST'),
    boundary('r2'), call('second', 'Grep'), receipt('SECOND', true)];
  if (restored) useMessageStore.getState().restoreSessionSnapshot(history, []);
  else useMessageStore.setState({ messages: history });
  render(<APISequenceDiagram />);
  expect(screen.getByText('2 次调用')).toBeInTheDocument();
  const source = screen.getByTestId('diagram-source').textContent!;
  expect(source.match(/A->>/g)).toHaveLength(2);
  expect(source).toMatch(/Read.*first[\s\S]+成功[\s\S]+Grep.*second[\s\S]+错误: SECOND/);
  fireEvent.click(screen.getByRole('button', { name: /Read\s*path/ }));
  expect(screen.getByText('FIRST')).toBeInTheDocument();
  expect(screen.queryByText('（失败）')).not.toBeInTheDocument();
  fireEvent.click(screen.getByRole('button', { name: /Grep\s*path/ }));
  expect(screen.getByText('SECOND')).toBeInTheDocument();
  expect(screen.getByText('（失败）')).toBeInTheDocument();
  expect(screen.queryByText('FIRST')).not.toBeInTheDocument();
  act(() => useMessageStore.getState().restoreSessionSnapshot(history, []));
  expect(screen.getByText('SECOND')).toBeInTheDocument();
  act(() => useSequenceViewStore.getState().applyVisualizationHint({ toolUseId: 'same' }));
  expect(screen.getByRole('status')).toHaveTextContent('多条');
  expect(screen.queryByText('Grep 详情')).not.toBeInTheDocument();
  act(() => useSequenceViewStore.getState().applyVisualizationHint({ toolUseId: 'same', runId: 'r2' }));
  expect(screen.getByText('SECOND')).toBeInTheDocument();
});

it('consumes each receipt once and does not carry pending calls across Run boundaries', () => {
  useMessageStore.setState({ messages: [
    boundary('r1'), call('first', 'Read'), boundary('r2'), receipt('orphan'),
    call('second', 'Read'), receipt('actual'), receipt('duplicate', true),
  ] });
  render(<APISequenceDiagram />);
  expect(screen.getByText('2 次调用')).toBeInTheDocument();
  const [first, second] = screen.getAllByRole('button', { name: /Read/ });
  fireEvent.click(first);
  expect(first).toHaveTextContent('结果待确认');
  expect(screen.queryByText('orphan')).not.toBeInTheDocument();
  fireEvent.click(second);
  expect(screen.getByText('actual')).toBeInTheDocument();
  expect(screen.getByTestId('diagram-source')).not.toHaveTextContent('duplicate');
});
