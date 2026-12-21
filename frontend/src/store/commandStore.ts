/**
 * commandStore — 命令列表存储
 * SPEC: §4.4 命令自动补全
 */

import { create } from 'zustand';
import type { CommandItem } from '@/utils/fuzzyMatch';

export interface CommandStoreState {
    commands: CommandItem[];
    loaded: boolean;
    loadCommands: () => Promise<void>;
}

export const useCommandStore = create<CommandStoreState>((set) => ({
    commands: [],
    loaded: false,
    loadCommands: async () => {
        try {
            const res = await fetch('/api/commands', { signal: AbortSignal.timeout(10000) });
            if (!res.ok) return;
            const data: unknown = await res.json();
            if (!Array.isArray(data)) return;
            const commands = data.filter(item => item && typeof item.name === 'string'
                && typeof item.description === 'string' && /^[a-z0-9-]+$/.test(item.name))
                .map(item => ({
                    name: item.name,
                    description: item.description,
                    category: 'builtin' as const,
                    commandType: item.commandType,
                    aliases: Array.isArray(item.aliases) ? item.aliases.filter((a: unknown) => typeof a === 'string') : [],
                }));
            set({ commands, loaded: true });
        } catch (err) {
            console.error('Failed to load commands:', err);
        }
    },
}));
