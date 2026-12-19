import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { normalizeTheme, useConfigStore } from '@/store/configStore';
import { SpiderFxLayer } from '../SpiderFxLayer';
import { GalaxyFxLayer } from '../GalaxyFxLayer';
import { SceneFxControls } from '../SceneFxControls';

const graphics = vi.hoisted(() => ({ spider: vi.fn(), galaxy: vi.fn(), stop: vi.fn() }));
vi.mock('../spider/renderer', () => ({ createSpiderScene: graphics.spider }));
vi.mock('../galaxy/controller', () => ({ createGalaxyController: graphics.galaxy }));
let reduced = false;
const listeners = new Set<() => void>();
beforeEach(() => {
    reduced = false;
    listeners.clear();
    vi.stubGlobal('matchMedia', vi.fn(() => ({
        get matches() { return reduced; },
        addEventListener: (_: string, callback: () => void) => listeners.add(callback),
        removeEventListener: (_: string, callback: () => void) => listeners.delete(callback),
    })));
    graphics.spider.mockImplementation(() => graphics.stop);
    graphics.galaxy.mockImplementation(() => graphics.stop);
    useConfigStore.getState().resetTheme();
});
afterEach(() => {
    cleanup();
    useConfigStore.getState().resetTheme();
    vi.clearAllMocks();
    vi.unstubAllGlobals();
});

async function settle() { await act(async () => { await Promise.resolve(); }); }

describe.each(['spider', 'galaxy'] as const)('%s explicit graphics preference', mode => {
    const label = mode === 'spider' ? '蜘蛛三维动效' : '银河三维动效';
    const key = mode === 'spider' ? 'spiderFx' : 'galaxyFx';
    it('defaults off and persists an explicit independent preference', async () => {
        expect(normalizeTheme(mode)[key]).toEqual({ enabled: false });
        useConfigStore.getState().setTheme({ mode, accentColor: '#C9578A' });
        render(<><SceneFxControls mode={mode} /><SpiderFxLayer /><GalaxyFxLayer /></>);
        await settle();
        expect(graphics.spider).not.toHaveBeenCalled();
        expect(graphics.galaxy).not.toHaveBeenCalled();
        fireEvent.click(screen.getByRole('switch', { name: label }));
        await settle();
        expect(graphics[mode]).toHaveBeenCalledOnce();
        expect(useConfigStore.getState().theme[key]).toEqual({ enabled: true });
        const other = mode === 'spider' ? 'galaxyFx' : 'spiderFx';
        expect(useConfigStore.getState().theme[other]).toEqual({ enabled: false });
        const persisted = localStorage.getItem('ai-coder-config')!;
        act(() => useConfigStore.getState().resetTheme());
        localStorage.setItem('ai-coder-config', persisted);
        await act(async () => { await useConfigStore.persist.rehydrate(); });
        expect(useConfigStore.getState().theme).toMatchObject({ mode, accentColor: '#C9578A', [key]: { enabled: true } });
        expect(normalizeTheme({ [key]: { enabled: 'invalid' } }, useConfigStore.getState().theme)[key]).toEqual({ enabled: true });
    });
    it('uses static rendering for system reduce and preserves the saved enabled preference', async () => {
        reduced = true;
        useConfigStore.getState().setTheme({ mode, [key]: { enabled: true } });
        const view = render(<><SceneFxControls mode={mode} /><SpiderFxLayer /><GalaxyFxLayer /></>);
        await settle();
        expect(graphics[mode]).not.toHaveBeenCalled();
        expect(screen.getByRole('switch', { name: label })).toHaveAttribute('aria-checked', 'true');
        expect(screen.getByText(/系统已开启减少动态效果/)).toBeInTheDocument();
        act(() => { reduced = false; listeners.forEach(listener => listener()); });
        await settle();
        expect(graphics[mode]).toHaveBeenCalledOnce();
        act(() => { reduced = true; listeners.forEach(listener => listener()); });
        expect(graphics.stop).toHaveBeenCalledOnce();
        expect(view.queryByTestId(`${mode}-fx-layer`)).toBeNull();
        expect(useConfigStore.getState().theme[key]).toEqual({ enabled: true });
        view.unmount();
        expect(listeners.size).toBe(0);
    });
    it('stops the mounted scene immediately when its explicit switch is disabled', async () => {
        useConfigStore.getState().setTheme({ mode, [key]: { enabled: true } });
        const view = render(<><SceneFxControls mode={mode} /><SpiderFxLayer /><GalaxyFxLayer /></>);
        await settle();
        fireEvent.click(screen.getByRole('switch', { name: label }));
        expect(graphics.stop).toHaveBeenCalledOnce();
        expect(view.queryByTestId(`${mode}-fx-layer`)).toBeNull();
    });
});
