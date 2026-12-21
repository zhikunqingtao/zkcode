import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { Brain, Check, FileText, LayoutGrid, Loader2, Plus, RefreshCw, Save, Trash2, X } from 'lucide-react';
import { generateUUID } from '@/utils/uuid';
import { useMemoryStore, type MemoryDocument, type MemoryEntry } from '@/store/memoryStore';
import { usePageExitGuard } from '@/hooks/usePageExitGuard';
import { useSessionStore } from '@/store/sessionStore';
import { useProjectStore } from '@/store/projectStore';
import { MemoryEditorPanel } from './MemoryEditorPanel';

interface MemoryPageProps {
  onClose: () => void;
}

type ViewMode = 'cards' | 'raw';

const MODE_OPTIONS: { id: ViewMode; label: string; icon: typeof LayoutGrid }[] = [
  { id: 'cards', label: '卡片', icon: LayoutGrid },
  { id: 'raw', label: '整篇', icon: FileText },
];

const SOURCE_BADGE: Record<MemoryEntry['source'], string> = {
  AUTO: 'bg-[var(--v2-bg-hover)] text-[var(--v2-text-2)]',
  USER: 'bg-accent2-soft text-accent2-ink',
  TOOL: 'bg-oksoft text-ok',
};

const formatSize = (bytes: number): string =>
  bytes < 1024 ? `${bytes} B` : `${(bytes / 1024).toFixed(1)} KB`;

const formatTime = (iso: string): string => {
  const date = new Date(iso);
  return Number.isNaN(date.getTime()) ? iso : date.toLocaleString();
};

/** 内容自适应高度的 textarea：挂载与输入时按 scrollHeight 重算。模块级定义保证 ref 身份稳定。 */
const autoResize = (el: HTMLTextAreaElement | null) => {
  if (!el) return;
  el.style.height = 'auto';
  el.style.height = `${el.scrollHeight}px`;
};

/**
 * 浏览器刷新/关闭守卫桥：usePageExitGuard 无 enabled 参数、挂载即生效，
 * 故仅在 dirty 时条件挂载本组件（与 App 的 MobileKeyboardBridge 同一模式），
 * 有未保存修改时拦截浏览器刷新/关闭标签页。
 */
const DirtyPageExitGuard = () => {
  usePageExitGuard();
  return null;
};

export function MemoryPage({ onClose }: MemoryPageProps) {
  const {
    content, entries, revision, updatedAt, size, maxSize, scope, projectPath, setScope,
    loading, saving, loaded, error, conflict, globalPreferencesEnabled,
    loadFile, saveRaw, saveEntries, setDirty,
  } = useMemoryStore();
  const projects = useProjectStore(s => s.projects);
  const activePath = useSessionStore(s => s.sessionId ? s.workingDirectory : null);
  const selectedPath = scope === 'project' ? projectPath : '';
  const extraPaths = [...new Set([activePath, selectedPath])].filter(
    (path): path is string => !!path && !projects.some(project => project.workspaceRoot === path),
  );
  useEffect(() => { void useProjectStore.getState().loadProjects(); }, []);
  const [mode, setMode] = useState<ViewMode>('cards');
  const [editedEntries, setEditedEntries] = useState<MemoryEntry[]>(entries);
  const [rawContent, setRawContent] = useState(content);
  const [savedHint, setSavedHint] = useState(false);

  // The store may fetch a newer revision while this mounted editor still owns
  // an older draft. Only its own acknowledged write can advance that draft.
  const draftBase = useRef(revision);
  const edits = useRef(0);
  const synced = useRef(0);
  const operation = useRef(0);
  const accept = useCallback((snapshot: Pick<MemoryDocument, 'entries' | 'content' | 'revision'>) => {
    draftBase.current = snapshot.revision;
    synced.current = edits.current;
    setEditedEntries(snapshot.entries);
    setRawContent(snapshot.content);
  }, []);

  // Scope follows the bound workspace on open and on a session switch.
  // Never redirect an in-progress edit to another project.
  useLayoutEffect(() => {
    const editor = operation;
    const current = useMemoryStore.getState();
    if (edits.current === synced.current && !current.saving
        && (current.scope === 'project' ? current.projectPath : '') !== (activePath ?? '')) {
      void setScope(activePath ? 'project' : 'global', activePath ?? '');
    } else {
      void loadFile();
    }
    return () => { editor.current++; };
  }, [activePath, loadFile, setScope]);

  // Switching scope is an explicit discard. A late response from another
  // scope is invalidated independently by the store.
  useLayoutEffect(() => {
    operation.current++;
    synced.current = edits.current;
    setSavedHint(false);
  }, [scope, projectPath]);
  useLayoutEffect(() => {
    if (synced.current === edits.current) accept({ content, entries, revision });
  }, [content, entries, revision, accept, scope, projectPath]);

  const markEdit = useCallback(() => {
    edits.current++;
    setSavedHint(false);
  }, []);

  // dirty 派生：当前模式的本地编辑态与已保存态的差异，同步进 store 供全局读取
  const cardsDirty = useMemo(
    () => JSON.stringify(editedEntries) !== JSON.stringify(entries),
    [editedEntries, entries],
  );
  const rawDirty = rawContent !== content;
  const dirtyNow = mode === 'cards' ? cardsDirty : rawDirty;
  useEffect(() => { setDirty(dirtyNow); }, [dirtyNow, entries, content, setDirty]);

  // 保存成功提示（2 秒自动消失）
  useEffect(() => {
    if (!savedHint) return;
    const timer = window.setTimeout(() => setSavedHint(false), 2000);
    return () => window.clearTimeout(timer);
  }, [savedHint]);

  const confirmDiscard = useCallback(
    () => !dirtyNow || window.confirm('有未保存的修改，确定要离开吗？'),
    [dirtyNow],
  );

  const switchMode = useCallback((next: ViewMode) => {
    if (saving || next === mode || !confirmDiscard()) return;
    operation.current++;
    accept({ entries, content, revision });
    setMode(next);
  }, [saving, mode, confirmDiscard, entries, content, revision, accept]);

  const handleClose = useCallback(() => {
    if (confirmDiscard()) onClose();
  }, [confirmDiscard, onClose]);

  const handleRefresh = useCallback(async () => {
    if (useMemoryStore.getState().saving || useMemoryStore.getState().loading) return;
    if ((dirtyNow || conflict) && !window.confirm('刷新将丢弃当前草稿，请先复制需要保留的内容。继续吗？')) return;
    const version = edits.current;
    const request = ++operation.current;
    setSavedHint(false);
    const snapshot = await loadFile();
    if (snapshot && request === operation.current && version === edits.current) accept(snapshot);
  }, [dirtyNow, conflict, loadFile, accept]);

  const handleSave = useCallback(async () => {
    if (useMemoryStore.getState().saving || useMemoryStore.getState().loading) return;
    const version = edits.current;
    const request = ++operation.current;
    const base = {
      revision: draftBase.current,
      onSaved: (snapshot: MemoryDocument) => {
        if (request !== operation.current) return;
        draftBase.current = snapshot.revision;
        if (version === edits.current) {
          accept(snapshot);
          setSavedHint(true);
        }
      },
    };
    if (mode === 'cards') await saveEntries(editedEntries, base);
    else await saveRaw(rawContent, base);
  }, [mode, editedEntries, rawContent, saveEntries, saveRaw, accept]);

  const updateEntry = useCallback((index: number, next: Partial<MemoryEntry>) => {
    markEdit();
    setEditedEntries(prev => prev.map((entry, i) => (i === index ? { ...entry, ...next } : entry)));
  }, [markEdit]);

  const removeEntry = useCallback((index: number) => {
    if (!window.confirm('确定删除这条记忆吗？')) return;
    markEdit();
    setEditedEntries(prev => prev.filter((_, i) => i !== index));
  }, [markEdit]);

  const addEntry = useCallback(() => {
    markEdit();
    setEditedEntries(prev => [...prev, {
      id: generateUUID(),
      source: 'USER',
      category: 'semantic',
      timestamp: new Date().toISOString(),
      content: '',
    }]);
  }, [markEdit]);

  const usageRatio = maxSize > 0 ? size / maxSize : 0;
  const nearLimit = usageRatio > 0.8;
  const saveDisabled = saving || loading || !loaded || conflict || !dirtyNow;
  const saveButton = (
    <button
      onClick={() => void handleSave()}
      disabled={saveDisabled}
      className={`panel-control inline-flex min-h-11 md:min-h-0 items-center gap-1.5 rounded-[10px] px-3 py-2 text-sm transition-interactive duration-fast
        focus-visible:outline-hidden focus-visible:ring-[3px] focus-visible:ring-accent2-ring disabled:cursor-not-allowed disabled:opacity-50
        ${dirtyNow && !conflict ? 'bg-accent2-strong text-white hover:bg-accent2' : 'bg-[var(--v2-bg-hover)] text-[var(--v2-text-2)]'}`}
      aria-label="保存记忆"
    >
      {saving ? <Loader2 className="h-4 w-4 animate-spin" /> : <Save className="h-4 w-4" />}
      保存
    </button>
  );

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-overlay2 backdrop-blur-[3px] max-md:p-0 md:p-3">
      {dirtyNow && <DirtyPageExitGuard />}
      <div className="flex h-full w-full flex-col overflow-hidden border border-hairline bg-surfacev2 shadow-e4 motion-safe:animate-scale-in md:h-[88vh] md:max-w-[900px] md:rounded-panel max-md:border-0">
        {/* 顶栏：标题 + 模式切换 + 保存 + 关闭 */}
        <header className="flex items-center justify-between gap-2 border-b border-[var(--v2-border-hairline)] px-4 md:px-6 py-4">
          <div className="flex min-w-0 items-center gap-2">
            <Brain className="h-5 w-5 shrink-0 text-accent2-ink" aria-hidden="true" />
            <h2 className="text-[var(--v2-text-1)] text-xl font-semibold whitespace-nowrap">记忆</h2>
            <div className="ml-1 flex rounded-[10px] border border-[var(--v2-border-hairline)] bg-[var(--v2-bg-sunken)] p-0.5" role="tablist" aria-label="记忆视图模式">
              {MODE_OPTIONS.map(({ id, label, icon: Icon }) => (
                <button
                  key={id}
                  role="tab"
                  aria-selected={mode === id}
                  disabled={saving}
                  onClick={() => switchMode(id)}
                  className={`flex min-h-11 md:min-h-9 items-center gap-1 rounded-[8px] px-3 text-sm transition-colors
                    focus-visible:outline-hidden focus-visible:ring-[3px] focus-visible:ring-accent2-ring
                    ${mode === id ? 'bg-surfacev2 text-[var(--v2-text-1)] shadow-e1' : 'text-[var(--v2-text-2)] hover:text-[var(--v2-text-1)]'}`}
                >
                  <Icon className="h-4 w-4" aria-hidden="true" />
                  {label}
                </button>
              ))}
            </div>
          </div>
          <div className="flex shrink-0 items-center gap-2">
            {savedHint && (
              <span className="flex items-center gap-1 text-sm text-ok" role="status">
                <Check className="h-4 w-4" aria-hidden="true" />已保存
              </span>
            )}
            <span className="max-md:hidden">{saveButton}</span>
            <button
              onClick={handleRefresh}
              disabled={loading || saving}
              className="dialog-control rounded-[10px] border border-[var(--v2-border-hairline)] p-2 max-md:min-h-11 max-md:min-w-11 text-[var(--v2-text-2)] hover:bg-[var(--v2-bg-hover)] disabled:opacity-50"
              aria-label="刷新记忆"
              title="刷新"
            >
              <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} />
            </button>
            <button
              onClick={handleClose}
              className="dialog-control rounded-[10px] p-2 max-md:min-h-11 max-md:min-w-11 text-[var(--v2-text-2)] hover:bg-[var(--v2-bg-hover)]"
              aria-label="关闭记忆页面"
            >
              <X className="h-5 w-5" />
            </button>
          </div>
        </header>

        <section className="space-y-1 border-b border-hairline px-4 py-2 text-sm md:px-6" aria-label="记忆生效范围">
          <div className="flex flex-wrap items-center gap-2">
            <label htmlFor="memory-target">保存到</label>
            <select id="memory-target" disabled={saving} aria-label="记忆范围" value={selectedPath || 'global'}
              onChange={event => {
                const path = event.target.value;
                if (confirmDiscard()) void setScope(path === 'global' ? 'global' : 'project', path === 'global' ? '' : path);
              }} className="min-w-0 max-w-full rounded-sm border border-hairline bg-surface2 p-2">
              <option value="global">全局记忆</option>
              {extraPaths.map(path => <option key={path} value={path}>{path}</option>)}
              {projects.map(project => <option key={project.id} value={project.workspaceRoot}>{project.name}（项目）</option>)}
            </select>
            {selectedPath && <span className="break-all">{selectedPath}</span>}
          </div>
          <p className="break-all text-t2">当前会话工作目录　{activePath || '未绑定'}</p>
          {selectedPath && activePath && selectedPath !== activePath &&
            <p className="text-warnstrong dark:text-warn">正在编辑其他项目，保存仅写入上方所选目录的记忆。</p>}
          <p className="text-t2">{scope === 'project'
            ? '同一工作目录的会话按上下文预算自动选取项目记忆。'
            : globalPreferencesEnabled === undefined ? '正在确认全局偏好设置。'
              : globalPreferencesEnabled
                ? '全局偏好已开启。允许使用记忆的持久主会话可自动参考用户保存的偏好，工具和自动生成的全局记录仅供查询。'
                : '全局偏好自动引用已关闭。全局记录仅供查询。'}</p>
        </section>

        {/* 冲突警示条 */}
        {conflict && (
          <div className="flex items-center justify-between gap-3 border-b border-warnsoft bg-warnsoft px-4 md:px-6 py-2.5 text-sm text-warnstrong dark:text-warn" role="alert">
            <span>内容已在别处被修改，请刷新后继续编辑</span>
            <button
              onClick={handleRefresh}
              disabled={loading || saving}
              className="panel-control shrink-0 rounded-[8px] border border-current px-3 py-1.5 min-h-11 md:min-h-0 text-[13px] hover:opacity-80"
            >
              刷新
            </button>
          </div>
        )}

        {/* 错误提示 */}
        {error && (
          <p className="border-b border-[var(--v2-border-hairline)] bg-errsoft px-4 md:px-6 py-2.5 text-sm text-err" role="alert">
            加载或保存失败：{error}
          </p>
        )}

        {/* 内容区 */}
        <main className="flex-1 overflow-y-auto px-4 md:px-6 py-4">
          {loading && !loaded ? (
            <div className="flex h-full flex-col items-center justify-center gap-3 py-16 text-sm text-[var(--v2-text-2)]">
              <Loader2 className="h-6 w-6 animate-spin" aria-hidden="true" />
              正在读取记忆文档…
            </div>
          ) : !loaded ? (
            <p className="py-8 text-center text-sm text-t2">未能读取记忆，请刷新后再编辑。</p>
          ) : mode === 'raw' ? (
            <div className="h-full">
              <MemoryEditorPanel content={rawContent} onChange={value => { markEdit(); setRawContent(value); }} disabled={!loaded} fileName={scope === 'global' ? '全局记忆文档' : '项目记忆文档'} dirty={rawDirty} />
            </div>
          ) : editedEntries.length === 0 ? (
            <div className="flex h-full flex-col items-center justify-center gap-3 py-16 text-center">
              <Brain className="h-10 w-10 text-[var(--v2-text-2)]" aria-hidden="true" />
              <p className="text-sm text-[var(--v2-text-2)]">暂无记忆，AI 会在对话中自动记录，你也可以手动添加</p>
              <button
                disabled={!loaded}
                onClick={addEntry}
                className="panel-control inline-flex min-h-11 items-center gap-1.5 rounded-[10px] border border-[var(--v2-border-hairline)] px-4 py-2 text-sm text-[var(--v2-text-1)] hover:bg-[var(--v2-bg-hover)]"
              >
                <Plus className="h-4 w-4" aria-hidden="true" />新增条目
              </button>
            </div>
          ) : (
            <div className="space-y-3">
              {editedEntries.map((entry, index) => (
                <article key={entry.id ?? index} className="rounded-[14px] border border-[var(--v2-border-hairline)] bg-[var(--v2-bg-sunken)] p-4">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className={`rounded-sm px-2 py-0.5 text-[13px] font-medium ${SOURCE_BADGE[entry.source] ?? SOURCE_BADGE.AUTO}`}>
                      {{ USER: '用户保存', TOOL: '工具生成', AUTO: '自动生成' }[entry.source] ?? entry.source}
                    </span>
                    <span className="rounded-sm bg-[var(--v2-bg-hover)] px-2 py-0.5 text-[13px] text-[var(--v2-text-2)]">{entry.category}</span>
                    <time className="text-[13px] text-[var(--v2-text-2)]">{formatTime(entry.timestamp)}</time>
                    <button
                      disabled={!loaded}
                      onClick={() => removeEntry(index)}
                      className="dialog-control ml-auto rounded-[8px] p-2 max-md:min-h-11 max-md:min-w-11 text-[var(--v2-text-2)] hover:bg-errsoft hover:text-err"
                      aria-label={`删除记忆条目 ${index + 1}`}
                      title="删除"
                    >
                      <Trash2 className="h-4 w-4" />
                    </button>
                  </div>
                  <textarea
                    disabled={!loaded}
                    ref={autoResize}
                    value={entry.content}
                    onChange={e => { updateEntry(index, { content: e.target.value }); autoResize(e.target); }}
                    rows={1}
                    className="mt-2 w-full resize-none overflow-hidden rounded-[10px] border border-transparent bg-transparent p-2 text-sm leading-relaxed text-[var(--v2-text-1)] outline-hidden focus:border-[var(--v2-border-hairline)] focus:bg-[var(--v2-bg-surface)]"
                    placeholder="记录一条记忆…"
                    aria-label={`记忆条目 ${index + 1} 内容`}
                  />
                </article>
              ))}
              <button
                disabled={!loaded}
                onClick={addEntry}
                className="panel-control flex min-h-11 w-full items-center justify-center gap-2 rounded-[14px] border border-dashed border-[var(--v2-border-hairline)] py-3 text-sm text-[var(--v2-text-2)] hover:bg-[var(--v2-bg-hover)] hover:text-[var(--v2-text-1)]"
              >
                <Plus className="h-4 w-4" aria-hidden="true" />新增条目
              </button>
            </div>
          )}
        </main>

        {/* 底栏：文件用量（移动端含固定保存按钮） */}
        <footer className="flex items-center justify-between gap-3 border-t border-[var(--v2-border-hairline)] px-4 md:px-6 py-3">
          <span className={`text-[13px] ${nearLimit ? 'text-warnstrong dark:text-warn' : 'text-[var(--v2-text-2)]'}`}>
            文档大小 {formatSize(size)}{maxSize > 0 ? ` / ${formatSize(maxSize)}` : ''}
            {nearLimit && '（接近上限）'}
          </span>
          {updatedAt && (
            <span className="hidden md:inline text-[13px] text-[var(--v2-text-2)]">更新于 {formatTime(updatedAt)}</span>
          )}
          <span className="md:hidden ml-auto">{saveButton}</span>
        </footer>
      </div>
    </div>
  );
}

export default MemoryPage;
