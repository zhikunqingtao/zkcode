import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { cloneElement, type ReactElement, type ReactNode } from 'react';
import { CodeComplexityTreemap } from './CodeComplexityTreemap';
import { useComplexityStore, type ComplexityNode } from '@/store/complexityStore';
import { useSessionStore } from '@/store/sessionStore';

vi.mock('recharts', () => ({
  ResponsiveContainer: ({ children }: { children: ReactNode }) => <>{children}</>,
  Tooltip: () => null,
  Treemap: ({ data, content }: { data: Record<string, unknown>[]; content: ReactElement }) => (
    <svg>{data.map((node, index) => cloneElement(content, { ...node, key: index, width: 220, height: 140 }))}</svg>
  ),
}));

beforeEach(() => {
  useComplexityStore.getState().reset();
  const file: ComplexityNode = { name: 'demo.ts', type: 'file', loc: 100, cc: 3, mi: 70, risk_level: 'A', language: 'TypeScript' };
  const root: ComplexityNode = { ...file, name: 'project', type: 'project', children: [
    { ...file, name: 'src', type: 'directory', children: [file] },
    { ...file, name: 'server.py', language: 'Python', risk_level: 'E' },
  ] };
  useComplexityStore.setState({ complexityTree: root, currentNode: root, currentDrillPath: [root] });
});

describe('complexity navigation and filters', () => {
  it('supports keyboard drill and breadcrumb return without changing the root data', () => {
    render(<CodeComplexityTreemap />);
    fireEvent.keyDown(screen.getByRole('button', { name: '展开 src' }), { key: 'Enter' });
    expect(screen.getByText('demo.ts')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'project' }));
    expect(screen.getByRole('button', { name: '展开 src' })).toBeInTheDocument();
    expect(useComplexityStore.getState().complexityTree?.children).toHaveLength(2);
  });

  it('combines language and risk filters and restores matches when risk is cleared', () => {
    render(<CodeComplexityTreemap />);
    fireEvent.click(screen.getByRole('button', { name: '所有语言' }));
    fireEvent.click(screen.getByRole('button', { name: 'Python' }));
    expect(screen.queryByRole('button', { name: '展开 src' })).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: '风险等级' }));
    fireEvent.click(screen.getByRole('checkbox', { name: 'A - 低风险' }));
    expect(screen.getByText('当前过滤条件下无匹配文件')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: '清除' }));
    expect(screen.getByText('server.py')).toBeInTheDocument();
  });

  it('keeps matching files inside unlabelled directories with lower aggregate risk', () => {
    const root = useComplexityStore.getState().complexityTree!;
    const src = { ...root.children![0], language: undefined, risk_level: 'B' as const };
    const tree = { ...root, children: [src, root.children![1]] };
    useComplexityStore.setState({ complexityTree: tree, currentNode: tree, currentDrillPath: [tree],
      languageFilter: 'TypeScript', riskLevelFilter: ['A'] });
    render(<CodeComplexityTreemap />);
    fireEvent.click(screen.getByRole('button', { name: '展开 src' }));
    expect(screen.getByText('demo.ts')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'project' }));
    fireEvent.click(screen.getByRole('button', { name: 'TypeScript' }));
    fireEvent.click(screen.getByRole('button', { name: 'Python' }));
    expect(screen.queryByRole('button', { name: '展开 src' })).not.toBeInTheDocument();
  });

  it('shows the single-file metrics when the parser reports no child methods', () => {
    const file: ComplexityNode = { type: 'file', name: 'lib.rs', loc: 70, cc: 4.25, mi: 81, risk_level: 'A', language: 'rust' };
    useComplexityStore.setState({ complexityTree: file, currentNode: file, currentDrillPath: [file] });
    render(<CodeComplexityTreemap />);
    expect(screen.getByRole('group', { name: '文件复杂度指标' })).toHaveTextContent('lib.rsALOC70CC4.3MI81.0');
    expect(screen.queryByText('该节点无子项')).not.toBeInTheDocument();
  });

  it('sends Rust through the authorized session and clears stale display filters on a new analysis', async () => {
    const previousSession = useSessionStore.getState().sessionId;
    useSessionStore.setState({ sessionId: 'rust-analysis' });
    useComplexityStore.setState({ languageFilter: 'python', riskLevelFilter: ['E'] });
    const file: ComplexityNode = { type: 'file', name: 'lib.rs', loc: 40, cc: 2, mi: 85, risk_level: 'A', language: 'rust' };
    const request = vi.spyOn(globalThis, 'fetch').mockResolvedValue(Response.json({
      success: true, data: {
        root: { type: 'project', name: 'project', children: [file] }, cached: false, truncated: false,
        stats: { total_files: 1, avg_cc: 2, high_risk_count: 0, analysis_time_ms: 1 },
        analysis_kind: 'heuristic', is_verification_evidence: false,
      },
    }));
    const { unmount } = render(<CodeComplexityTreemap />);
    try {
      expect(screen.getByLabelText('复杂度分析语言')).toHaveValue('');
      fireEvent.change(screen.getByLabelText('复杂度分析语言'), { target: { value: 'rust' } });
      fireEvent.click(screen.getByRole('button', { name: '分析复杂度' }));
      expect(await screen.findByText('lib.rs')).toBeInTheDocument();
      const [path, options] = request.mock.calls[0];
      expect(path).toBe('/api/code-quality/complexity');
      expect(JSON.parse(String(options?.body))).toMatchObject({ languages: ['rust'], sessionId: 'rust-analysis' });
    } finally {
      unmount();
      request.mockRestore();
      useSessionStore.setState({ sessionId: previousSession });
    }
  });
});

it('has an explicit first analysis action and only prefills visualization hints', () => {
  useComplexityStore.getState().reset();
  useComplexityStore.getState().applyVisualizationHint({ target_path: 'src', languages: ['python'] });
  const fetch = vi.spyOn(useComplexityStore.getState(), 'fetchComplexity').mockResolvedValue();
  const { unmount } = render(<CodeComplexityTreemap />);
  expect(screen.getByLabelText('复杂度分析目标路径')).toHaveValue('src');
  expect(fetch).not.toHaveBeenCalled();
  fireEvent.click(screen.getByRole('button', { name: '分析复杂度' }));
  expect(fetch).toHaveBeenCalledWith('', 'src', ['python']);
  unmount(); fetch.mockRestore();
});
