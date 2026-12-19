import { useSyncExternalStore } from 'react';
import { useConfigStore } from '@/store/configStore';

const query = '(prefers-reduced-motion: reduce)';
const getReducedMotion = () => typeof window === 'undefined' || !window.matchMedia
    ? true : window.matchMedia(query).matches;
const subscribe = (notify: () => void) => {
    if (typeof window === 'undefined' || !window.matchMedia) return () => {};
    const media = window.matchMedia(query);
    media.addEventListener('change', notify);
    return () => media.removeEventListener('change', notify);
};

export function useSystemReducedMotion(): boolean {
    return useSyncExternalStore(subscribe, getReducedMotion, () => true);
}

/** The static skin remains available without importing or starting its graphics. */
export function useSceneFxEnabled(mode: 'spider' | 'galaxy'): boolean {
    const requested = useConfigStore(state => state.theme.mode === mode
        && (mode === 'spider' ? state.theme.spiderFx?.enabled : state.theme.galaxyFx?.enabled) === true);
    return !useSystemReducedMotion() && requested;
}
