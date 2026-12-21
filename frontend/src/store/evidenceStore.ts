import { create } from 'zustand';
import { useSessionStore } from './sessionStore';

export interface EvidenceItem {
    id: string;
    /** "command" | "screenshot" | "video" | "har" | "console" | "test" | "diff" | ... */
    type: string;
    summary: string | null;
    blobSha256: string | null;
    producerInvocationId?: string | null;
    meta: Record<string, unknown> | null;
}

export interface EvidenceBundle {
    bundleId: string;
    sessionId: string;
    agentId: string | null;
    /** "journey" | "qa" | "visual" | "repro" | ... */
    kind: string;
    claim: string | null;
    /** Provenance of the verdict; model assertions cannot satisfy verification. */
    origin: 'machine' | 'modelAssertion' | 'human';
    /** Durable physical tool invocation that produced the evidence, when present. */
    producerInvocationId: string | null;
    runId: string | null;
    /** "verified" | "failed" | "inconclusive" */
    verdict: string;
    items: EvidenceItem[];
    /** ISO-8601 */
    createdAt: string;
}

/** Notification metadata is not a decision, a permission or a verification result. */
export interface VerifyAttention {
    sessionId: string;
    runId: string;
    bundleId: string;
    timestamp: string;
}

export function isEvidenceBundle(value: unknown, sessionId: string): value is EvidenceBundle {
    if (!value || typeof value !== 'object') return false;
    const row = value as Partial<EvidenceBundle>;
    return row.sessionId === sessionId && typeof row.bundleId === 'string' && !!row.bundleId
        && typeof row.kind === 'string' && typeof row.createdAt === 'string'
        && typeof row.verdict === 'string' && (row.claim == null || typeof row.claim === 'string')
        && ['machine', 'human', 'modelAssertion'].includes(row.origin ?? '')
        && Array.isArray(row.items) && row.items.every(item =>
            typeof item?.id === 'string' && typeof item.type === 'string'
            && (item.summary == null || typeof item.summary === 'string')
            && (item.blobSha256 == null || typeof item.blobSha256 === 'string'));
}

export function isFailedJourney(bundle: EvidenceBundle): boolean {
    return bundle.verdict === 'failed' && bundle.origin === 'machine' && bundle.agentId === null
        && ['browser_journey', 'http_journey'].includes(bundle.kind)
        && typeof bundle.runId === 'string' && !!bundle.runId
        && typeof bundle.producerInvocationId === 'string' && !!bundle.producerInvocationId;
}

interface EvidenceState {
    revision: number;
    currentBundle: EvidenceBundle | null;
    historySessionId: string | null;
    sessionBundles: VerifyAttention[];
    loading: boolean;
    error: string | null;
    attentions: VerifyAttention[];
    fetchSessionBundles: (sessionId: string) => () => void;
    addAttention: (attention: VerifyAttention) => void;
    dismissAttention: (bundleId: string) => void;
    clearCurrentBundle: () => void;
    reset: () => void;
}

const initial = {
    currentBundle: null,
    historySessionId: null,
    sessionBundles: [],
    loading: false,
    error: null,
    attentions: [],
};

let historyRequest: AbortController | null = null;
export const useEvidenceStore = create<EvidenceState>((set, get) => ({
    revision: 0,
    ...initial,
    // Only the explicit history button reads the full REST list. Store IDs,
    // never the complete history of metadata, screenshots or claims.
    fetchSessionBundles: sessionId => {
        if (!sessionId || useSessionStore.getState().sessionId !== sessionId) return () => {};
        historyRequest?.abort();
        const controller = new AbortController();
        historyRequest = controller;
        const { signal } = controller;
        const current = () => !signal.aborted && historyRequest === controller
            && useSessionStore.getState().sessionId === sessionId;
        set({ loading: true, historySessionId: null, sessionBundles: [], error: null });
        const deadline = window.setTimeout(() => {
            if (!current()) return;
            controller.abort();
            set({ loading: false, error: '读取验证记录超时。' });
        }, 15000);
        void fetch(`/api/evidence/session/${encodeURIComponent(sessionId)}`, {
            headers: { 'X-Session-Id': sessionId }, cache: 'no-store', redirect: 'error', signal,
        }).then(async response => {
            if (!response.ok) throw new Error();
            const rows: unknown = await response.json();
            if (!current()) return;
            if (!Array.isArray(rows) || !rows.every(row => isEvidenceBundle(row, sessionId))) throw new Error();
            const sessionBundles = rows.filter(isFailedJourney)
                .map(row => ({ bundleId: row.bundleId, sessionId, runId: row.runId!, timestamp: row.createdAt }));
            set({ sessionBundles, historySessionId: sessionId, loading: false });
        }).catch(() => {
            if (current()) set({ loading: false, error: '未能读取当前会话的验证记录。' });
        }).finally(() => window.clearTimeout(deadline));
        return () => {
            window.clearTimeout(deadline);
            controller.abort();
            if (historyRequest === controller) {
                historyRequest = null;
                set({ loading: false, historySessionId: null, sessionBundles: [], error: null });
            }
        };
    },
    addAttention: attention => {
        if (attention.sessionId !== useSessionStore.getState().sessionId) return;
        const { attentions } = get();
        if (attentions.some(row => row.bundleId === attention.bundleId)) return;
        set({ attentions: [attention, ...attentions].slice(0, 50) });
    },
    dismissAttention: bundleId => set(state => ({
        attentions: state.attentions.filter(row => row.bundleId !== bundleId),
    })),
    clearCurrentBundle: () => set({ currentBundle: null }),
    reset: () => {
        historyRequest?.abort();
        historyRequest = null;
        set({ ...initial, revision: get().revision + 1 });
    },
}));

// Also clear on returning home without a new session_restored frame.
useSessionStore.subscribe(state => state.sessionId, () => useEvidenceStore.getState().reset());
