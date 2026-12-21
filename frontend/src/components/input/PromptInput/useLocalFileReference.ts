import { useCallback, useEffect, useRef, useState, type Dispatch, type SetStateAction } from 'react';
import type { PickedLocalFile } from '@/types';
import { useNotificationStore } from '@/store/notificationStore';
import { capturePromptDraftTarget, usePromptDraftStore } from '@/store/promptDraftStore';
import { usePromptDraftKey } from './usePromptDraftKey';
export type { PickedLocalFile } from '@/types';
export const formatFileSize = (bytes: number) => bytes < 1024 ? `${bytes} B` : bytes < 1024 * 1024 ? `${(bytes / 1024).toFixed(1)} KB` : `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
const EMPTY: PickedLocalFile[] = [];
const NATIVE_TITLE = '引用本地文件路径';
const CAPABILITY_TTL = 30_000;

async function checkNativePicker(signal: AbortSignal) {
    const response = await fetch('/api/files/reference-capability', { cache: 'no-store', signal });
    if (!response.ok) throw new Error(`无法检查本地文件引用能力（HTTP ${response.status}），请重试`);
    const data: { mode?: unknown; error?: unknown } | null = await response.json().catch(() => null);
    if (data?.mode === 'native_path') return;
    if (data?.mode === 'unavailable') {
        throw new Error(typeof data.error === 'string' && data.error.trim()
            ? data.error : '当前环境不能引用本地文件路径，可用 @ 引用工作区内的文件。');
    }
    throw new Error('本地文件引用能力响应无效，请重试');
}

export interface UseLocalFileReferenceParams { sessionId?: string | null; disabled: boolean; runActive: boolean; compacting: boolean; isSubmitting: boolean; isUploadingPaste: boolean }
/** Native paths remain local. A late picker response belongs only to its original draft. */
export function useLocalFileReference({sessionId, disabled, runActive, compacting, isSubmitting, isUploadingPaste}: UseLocalFileReferenceParams) {
    const draftKey = usePromptDraftKey(sessionId);
    const localFiles = usePromptDraftStore(s => s.drafts[draftKey]?.localFiles ?? EMPTY);
    const [isPickingLocalFile, setPicking] = useState(false);
    const [checking, setChecking] = useState(false);
    const [title, setTitle] = useState(NATIVE_TITLE);
    const nativeUntil = useRef(0);
    const pending = useRef<AbortController | null>(null);
    const blocked = disabled || runActive || compacting || isSubmitting || isUploadingPaste;
    useEffect(() => {
        setChecking(false);
        setPicking(false);
        return () => {
            pending.current?.abort();
            pending.current = null;
        };
    }, [draftKey, blocked]);
    const setLocalFiles = useCallback<Dispatch<SetStateAction<PickedLocalFile[]>>>(value => usePromptDraftStore.getState().setLocalFiles(draftKey, value), [draftKey]);
    const handlePickLocalFile = useCallback(async () => {
        if (blocked || pending.current) return;
        const request = new AbortController();
        pending.current = request;
        const target = capturePromptDraftTarget(draftKey);
        let timedOut = false;
        try {
            // Probe on demand. Only the picker button waits for the probe;
            // sending a draft invalidates it before any dialog can open.
            if (performance.now() >= nativeUntil.current) {
                setChecking(true);
                const timer = setTimeout(() => { timedOut = true; request.abort(); }, 5000);
                try {
                    await checkNativePicker(request.signal);
                } finally {
                    clearTimeout(timer);
                }
                if (pending.current !== request || request.signal.aborted || target() !== draftKey) return;
                nativeUntil.current = performance.now() + CAPABILITY_TTL;
                setChecking(false);
            }
            setTitle(NATIVE_TITLE);
            setPicking(true);
            const response = await fetch('/api/files/pick', { method: 'POST', headers: { 'X-Zhikun-Native-Picker': '1' } });
            if (response.status === 204) return;
            if (response.status === 403 || response.status === 501) throw new Error('当前连接不能使用本地文件选择器，请通过本机桌面直接访问或用 @ 引用工作区文件。');
            if (!response.ok) throw new Error(`选择本地文件失败（HTTP ${response.status}）`);
            const data: unknown = await response.json();
            const files = (data as {files?: unknown})?.files;
            if (!Array.isArray(files) || !files.every(f => f && typeof f.path === 'string' && f.path.length > 0 && typeof f.name === 'string' && typeof f.size === 'number' && Number.isFinite(f.size) && f.size >= 0)) throw new Error('服务返回了无效的文件路径');
            const key = target();
            if (pending.current !== request || key === undefined) return;
            usePromptDraftStore.getState().setLocalFiles(key, previous => [...new Map([...previous, ...files as PickedLocalFile[]].map(f => [f.path, f])).values()]);
        } catch (error) {
            if (pending.current !== request) return;
            nativeUntil.current = 0;
            const message = timedOut ? '检查本地文件引用能力超时，请重试'
                : error instanceof Error && error.name === 'Error' ? error.message : '无法连接本地文件选择服务，请重试';
            setTitle(message);
            useNotificationStore.getState().addNotification({key: 'native-file-picker', level: 'error', message});
        } finally {
            if (pending.current === request) {
                pending.current = null;
                setChecking(false);
                setPicking(false);
            }
        }
    }, [blocked, draftKey]);
    return {localFiles, setLocalFiles, isPickingLocalFile, fileReferenceBusy: checking || isPickingLocalFile,
        fileReferenceTitle: checking ? '正在检查本地文件引用能力' : title,
        handlePickLocalFile, handleFileReferenceClick: handlePickLocalFile};
}
