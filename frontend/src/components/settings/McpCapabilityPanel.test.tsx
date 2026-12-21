import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import { useMcpCapabilityStore } from '@/store/mcpCapabilityStore';
import { useMcpServiceStore } from '@/store/mcpServiceStore';
import { McpManagementPage } from '../mcp/McpManagementPage';
import { McpCapabilityPanel } from './McpCapabilityPanel';

const alpha = { name: 'alpha', transport: 'STDIO', scope: 'USER', enabled: true, status: 'connected', toolCount: 0 };
const beta = { ...alpha, name: 'beta', enabled: false, status: 'disabled' };
const research = {
  id: 'tool#2', toolName: 'paperSearch', name: '论文目录', briefDescription: '查看期刊',
  sseUrl: 'https://dashscope.aliyuncs.com/beta/sse', domain: 'academic_research',
  timeoutMs: 0, videoCallEnabled: false, enabled: false, childAgentAccess: 'denied',
};
const news = { id: 'news', name: '新闻检索', domain: 'news', serverKey: 'alpha', timeoutMs: 10, videoCallEnabled: false, enabled: true };
const catalog = { capabilities: [news, research], total: 2, enabledCount: 1 };
const services = { services: [alpha, beta] };

beforeEach(() => {
  useMcpServiceStore.setState(useMcpServiceStore.getInitialState());
  useMcpCapabilityStore.setState(useMcpCapabilityStore.getInitialState());
});
afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

function stubDirectory() {
  const fetch = vi.fn(async (path: string, options?: RequestInit) => {
    if (!options && path === '/api/mcp/capabilities') return Response.json(catalog);
    if (!options && path === '/api/mcp/services') return Response.json(services);
    throw new Error('unexpected call');
  });
  vi.stubGlobal('fetch', fetch);
  return fetch;
}

it('searches tools across domains and disabled services without counting them as published', async () => {
  const fetch = stubDirectory();
  render(<McpManagementPage onClose={vi.fn()} />);
  await screen.findByRole('article', { name: '论文目录' });
  const search = screen.getByRole('searchbox', { name: '搜索已登记工具' });
  for (const value of [' 学术 ', 'PAPERSEARCH', '期刊', 'beta']) {
    fireEvent.change(search, { target: { value } });
    expect(screen.getByRole('article', { name: '论文目录' })).toBeInTheDocument();
    expect(screen.queryByRole('article', { name: '新闻检索' })).toBeNull();
  }
  fireEvent.change(search, { target: { value: 'dashscope.aliyuncs.com' } });
  expect(screen.getByText('没有匹配的已登记工具')).toBeInTheDocument();
  fireEvent.click(screen.getByRole('tab', { name: '服务' }));
  await screen.findByRole('switch', { name: 'beta 服务' });
  fireEvent.change(screen.getByRole('searchbox', { name: '搜索服务或工具' }), { target: { value: '学术' } });
  expect(screen.queryByRole('switch', { name: 'alpha 服务' })).toBeNull();
  expect(screen.getByText('paperSearch').closest('details')).toHaveAttribute('open');
  expect(screen.getByText(/0 个可调用工具/)).toBeInTheDocument();
  expect(fetch.mock.calls.every(([, options]) => !options)).toBe(true);
});

it('counts the full registry after a filtered toggle, keeps the service disabled, and blocks duplicate writes', async () => {
  const fetch = stubDirectory();
  render(<McpCapabilityPanel />);
  fireEvent.click(await screen.findByRole('button', { name: '学术' }));
  expect(screen.queryByRole('article', { name: '新闻检索' })).toBeNull();
  expect(screen.getByRole('button', { name: '测试连接' })).toBeDisabled();
  const toggle = screen.getByRole('switch', { name: '论文目录 工具' });
  let finish!: (response: Response) => void;
  fetch.mockImplementationOnce(() => new Promise<Response>(resolve => { finish = resolve; }));
  fireEvent.click(toggle);
  fireEvent.click(toggle);
  expect(toggle).toBeDisabled();
  expect(toggle).toHaveAttribute('aria-checked', 'false');
  await act(async () => finish(Response.json({ id: research.id, enabled: true, status: 'service_disabled' })));
  expect(toggle).toHaveAttribute('aria-checked', 'true');
  expect(screen.getByText(/已登记 2 个工具，开关开启 2 个/)).toBeInTheDocument();
  expect(screen.getByText('beta · 服务已关闭')).toBeInTheDocument();
  expect(fetch.mock.calls.filter(([, options]) => !!options)).toEqual([
    ['/api/mcp/capabilities/tool%232/toggle?enabled=true', { method: 'PATCH' }],
  ]);
});

it('keeps the draft after a failed save and round trips legacy URLs and the latest policy on retry', async () => {
  const fetch = stubDirectory();
  render(<McpCapabilityPanel />);
  const tool = await screen.findByRole('article', { name: '论文目录' });
  fireEvent.click(within(tool).getByRole('button', { name: '编辑' }));
  const url = screen.getByLabelText('Server URL');
  expect(url).toHaveValue(research.sseUrl);
  const updated = 'https://dashscope.aliyuncs.com/beta/mcp';
  fireEvent.change(url, { target: { value: updated } });
  fetch.mockResolvedValueOnce(Response.json({ message: 'internal detail' }, { status: 400 }));
  fetch.mockResolvedValueOnce(Response.json({
    ...catalog, capabilities: [news, { ...research, enabled: true, timeoutMs: 2000 }], enabledCount: 2,
  }));
  await act(async () => fireEvent.click(screen.getByRole('button', { name: '保存' })));
  expect(screen.getByRole('alert')).toHaveTextContent('已重新读取目录');
  expect(url).toHaveValue(updated);
  expect(screen.getByRole('spinbutton')).toHaveValue(2000);
  const latest = useMcpCapabilityStore.getState().capabilities[1];
  expect(latest).toMatchObject({ enabled: true, timeoutMs: 2000 });
  fetch.mockResolvedValueOnce(Response.json({ ...latest, url: updated }));
  await act(async () => fireEvent.click(screen.getByRole('button', { name: '保存' })));
  expect(screen.queryByRole('dialog', { name: '编辑 MCP 工具' })).toBeNull();
  const writes = fetch.mock.calls.filter(([, options]) => options?.method === 'PUT');
  expect(writes).toHaveLength(2);
  expect(JSON.parse(String(writes[1][1]?.body))).toEqual({ ...latest, url: updated });
});

it('rejects mismatched responses and reconciles changed preferences without replaying a toggle', async () => {
  const fetch = stubDirectory();
  render(<McpCapabilityPanel />);
  const article = within(await screen.findByRole('article', { name: '新闻检索' }));
  fetch.mockResolvedValueOnce(Response.json({ id: research.id, status: 'reachable', serverKey: 'beta' }));
  await act(async () => fireEvent.click(article.getByRole('button', { name: '测试连接' })));
  expect(article.getByRole('status')).toHaveTextContent('未能确认');
  fetch.mockResolvedValueOnce(Response.json({ id: research.id, enabled: false, status: 'disabled' }));
  await act(async () => fireEvent.click(article.getByRole('switch')));
  expect(screen.getByRole('alert')).toHaveTextContent('已重新读取目录');
  expect(screen.getByRole('switch', { name: '新闻检索 工具' })).toHaveAttribute('aria-checked', 'true');
  expect(fetch.mock.calls.filter(([, options]) => options?.method === 'PATCH')).toHaveLength(1);
});

it('prevents a stale list from superseding a newer refresh or a switch', async () => {
  const fetch = stubDirectory();
  let finish!: (response: Response) => void;
  fetch.mockImplementationOnce(() => new Promise<Response>(resolve => { finish = resolve; }));
  const store = useMcpCapabilityStore.getState();
  const stale = store.loadCapabilities();
  await store.loadCapabilities();
  fetch.mockResolvedValueOnce(Response.json({ id: 'news', enabled: false, status: 'disabled' }));
  await store.toggleCapability('news', false);
  finish(Response.json(catalog));
  await stale;
  expect(useMcpCapabilityStore.getState().enabledCount).toBe(0);
});
