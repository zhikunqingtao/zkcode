import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { useMcpStore } from '@/store/mcpStore';
import { useMcpServiceStore } from '@/store/mcpServiceStore';
import { PromptsTab } from './PromptsTab';

const alpha = { serverName: 'alpha', name: 'review', description: 'Review A', arguments: [
  { name: 'topic', required: true }, { name: 'privateNote', required: false },
] };
const beta = { serverName: 'beta', name: 'review', description: 'Review B', arguments: [{ name: 'topic', required: true }] };
const directory = { prompts: { alpha: [alpha], beta: [beta] }, totalCount: 2 };
const result = (serverName: string) => Response.json({ success: true, serverName, promptName: 'review',
  messages: [{ role: 'user', content: serverName + ' response' }] });

beforeEach(() => {
  useMcpStore.setState(useMcpStore.getInitialState());
  useMcpServiceStore.setState(useMcpServiceStore.getInitialState());
});
afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

it('scopes arguments and late responses to the correct server even for same-name prompts', async () => {
  let finish!: (response: Response) => void;
  const fetch = vi.fn().mockResolvedValueOnce(Response.json(directory))
    .mockImplementationOnce(() => new Promise<Response>(resolve => { finish = resolve; }))
    .mockResolvedValueOnce(result('beta'));
  vi.stubGlobal('fetch', fetch);
  render(<PromptsTab />);
  fireEvent.click(await screen.findByRole('button', { name: /Review A/ }));
  fireEvent.change(screen.getByLabelText('topic'), { target: { value: 'for alpha' } });
  fireEvent.change(screen.getByLabelText('privateNote'), { target: { value: 'only alpha' } });
  fireEvent.click(screen.getByRole('button', { name: 'Execute Prompt' }));
  fireEvent.click(screen.getByRole('button', { name: /Review B/ }));
  expect(screen.getByLabelText('topic')).toHaveValue('');
  expect(screen.queryByLabelText('privateNote')).toBeNull();
  fireEvent.change(screen.getByLabelText('topic'), { target: { value: 'for beta' } });
  fireEvent.click(screen.getByRole('button', { name: 'Execute Prompt' }));
  await screen.findByText('beta response');
  expect(JSON.parse(fetch.mock.calls[2][1].body)).toEqual({
    promptName: 'review', server: 'beta', arguments: { topic: 'for beta' },
  });
  await act(async () => finish(result('alpha')));
  expect(screen.queryByText('alpha response')).toBeNull();
  expect(screen.getByText('beta response')).toBeInTheDocument();
});

it('rejects misattributed prompt replies and clears stale selections when the catalog fails', async () => {
  vi.stubGlobal('fetch', vi.fn().mockResolvedValueOnce(Response.json(directory))
    .mockResolvedValueOnce(result('beta')).mockResolvedValueOnce(new Response('', { status: 503 })));
  render(<PromptsTab />);
  fireEvent.click(await screen.findByRole('button', { name: /Review A/ }));
  fireEvent.change(screen.getByLabelText('topic'), { target: { value: 'input' } });
  fireEvent.click(screen.getByRole('button', { name: 'Execute Prompt' }));
  await screen.findByText(/未取得匹配/);
  expect(screen.queryByText('beta response')).toBeNull();
  fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
  expect(await screen.findByRole('alert')).toHaveTextContent('读取提示模板失败');
  expect(useMcpStore.getState().selectedPrompt).toBeNull();
});

it('disabling a service invalidates pending prompt output and retains other services’ data', async () => {
  let finish!: (response: Response) => void;
  const service = { name: 'alpha', transport: 'STDIO', scope: 'USER', toolCount: 0, enabled: true, status: 'connected' };
  useMcpServiceStore.setState({ services: [service] });
  useMcpStore.setState({
    selectedResource: { serverName: 'beta', uri: 'info', name: 'info', description: '', mimeType: 'text/plain' },
    resourceContent: 'beta notes',
  });
  vi.stubGlobal('fetch', vi.fn().mockResolvedValueOnce(Response.json(directory))
    .mockImplementationOnce(() => new Promise<Response>(resolve => { finish = resolve; }))
    .mockResolvedValueOnce(Response.json({ ...service, enabled: false, status: 'disabled' })));
  const store = useMcpStore.getState();
  await store.fetchPrompts();
  store.selectPrompt(useMcpStore.getState().prompts[0]);
  const pending = store.executePrompt('review', 'alpha', { topic: 'test' });
  expect(await useMcpServiceStore.getState().setEnabled('alpha', false)).toBe(true);
  finish(result('alpha'));
  await pending;
  expect(useMcpStore.getState()).toMatchObject({
    selectedPrompt: null, promptResult: null, executingPrompt: false, resourceContent: 'beta notes',
    prompts: [{ serverName: 'beta' }],
  });
});
