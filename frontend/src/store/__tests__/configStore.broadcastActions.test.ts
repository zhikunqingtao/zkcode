import { afterEach, describe, expect, it, vi } from 'vitest';

class ConfigBroadcastChannel {
    static instances: ConfigBroadcastChannel[] = [];
    onmessage: ((event: MessageEvent) => void) | null = null;
    postMessage = vi.fn();
    close = vi.fn();
    constructor(readonly name: string) { ConfigBroadcastChannel.instances.push(this); }
}

afterEach(() => {
    ConfigBroadcastChannel.instances = [];
    localStorage.clear();
    vi.unstubAllGlobals();
    vi.resetModules();
});

describe('ConfigStore production broadcast', () => {
    it('merges persisted data without dropping actions or local state and without an echo', async () => {
        vi.resetModules();
        vi.stubGlobal('BroadcastChannel', ConfigBroadcastChannel);
        const { useConfigStore } = await import('../configStore');
        const channel = ConfigBroadcastChannel.instances.find(item => item.name === 'ai-coder-config-broadcast')!;
        const before = useConfigStore.getState();
        channel.postMessage.mockClear();
        channel.onmessage?.(new MessageEvent('message', { data: {
            type: 'STATE_UPDATE', senderId: 'another-browser-tab',
            state: { theme: { ...before.theme, mode: 'dark' }, themePreferenceSet: true },
        } }));
        expect(useConfigStore.getState().theme.mode).toBe('dark');
        expect(useConfigStore.getState().setTheme).toBe(before.setTheme);
        expect(useConfigStore.getState().loadConfig).toBe(before.loadConfig);
        expect(useConfigStore.getState().setAsrContextEnabled).toBe(before.setAsrContextEnabled);
        expect(useConfigStore.getState().locale).toBe(before.locale);
        expect(channel.postMessage).not.toHaveBeenCalled();
        expect(JSON.parse(localStorage.getItem('ai-coder-config')!).state.theme.mode).toBe('dark');
        useConfigStore.getState().setTheme({ mode: 'system' });
        expect(useConfigStore.getState().theme.mode).toBe('system');
        expect(channel.postMessage).toHaveBeenCalledOnce();
        expect(channel.postMessage.mock.calls[0][0].state).not.toHaveProperty('setTheme');
    });
});
