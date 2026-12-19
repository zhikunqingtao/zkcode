import { act, cleanup, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { useConfigStore } from '@/store/configStore';
import { initMermaid, renderMermaid } from '@/utils/mermaid-config';
import MermaidBlock from './MermaidBlock';

vi.mock('@/utils/mermaid-config', () => ({
    initMermaid: vi.fn(),
    renderMermaid: vi.fn(),
}));

const initialConfig = useConfigStore.getState();
const code = 'graph LR\nA --> B';

function setUpSystemTheme() {
    const media = Object.assign(new EventTarget(), { matches: false });
    vi.stubGlobal('matchMedia', (query: string) => {
        expect(query).toBe('(prefers-color-scheme: dark)');
        return media;
    });
    useConfigStore.getState().setTheme({ mode: 'system' });
    render(<MermaidBlock code={code} />);
    return (matches: boolean) => act(() => {
        media.matches = matches;
        media.dispatchEvent(Object.assign(new Event('change'), { matches }));
    });
}

describe('MermaidBlock system theme', () => {
    beforeEach(() => {
        vi.mocked(renderMermaid).mockImplementation(async () => {
            const [palette, , mode] = vi.mocked(initMermaid).mock.lastCall!;
            return { svg: `<svg><text>${mode}-${palette}</text></svg>` };
        });
    });

    afterEach(() => {
        cleanup();
        useConfigStore.setState(initialConfig);
        vi.unstubAllGlobals();
        vi.clearAllMocks();
    });

    it('uses the current palette when returning to system mode after a fixed theme', async () => {
        const setDark = setUpSystemTheme();
        await screen.findByText('system-light');
        act(() => useConfigStore.getState().setTheme({ mode: 'light' }));
        await screen.findByText('light-light');
        setDark(true);
        expect(renderMermaid).toHaveBeenCalledTimes(2);
        act(() => useConfigStore.getState().setTheme({ mode: 'system' }));
        await screen.findByText('system-dark');
    });

    it('reacts to system changes in place and reuses the matching SVG on switching back', async () => {
        const setDark = setUpSystemTheme();
        await screen.findByText('system-light');
        setDark(true);
        await screen.findByText('system-dark');
        setDark(false);
        await screen.findByText('system-light');
        expect(renderMermaid).toHaveBeenCalledTimes(2);
    });
});
