import { KeybindingsEditor } from './KeybindingsEditor';
import { getPermissionModeLabel, getPermissionModeDescription } from '@/components/layout/StatusBar';
import { useState } from 'react';
import { McpCapabilityPanel } from './McpCapabilityPanel';
import { PromptsTab } from './PromptsTab';
import { ThemePicker } from '@/components/theme/ThemePicker';
import { useSessionPermissionSelection } from '@/hooks/useSessionPermissionSelection';
import { useSessionModelSelection } from '@/hooks/useSessionModelSelection';
import { useModelStore } from '@/store/modelStore';
import { useSessionStore } from '@/store/sessionStore';
import { PERMISSION_MODES } from '@/types';

/** 设置面板 Tab 类型 */
type SettingsTab = 'model' | 'theme' | 'permission' | 'keybindings' | 'mcp' | 'prompts';

interface SettingsTabConfig {
  id: SettingsTab;
  label: string;
  icon: string;
}

const TABS: SettingsTabConfig[] = [
  { id: 'model', label: 'Model', icon: '🤖' },
  { id: 'theme', label: 'Theme', icon: '🎨' },
  { id: 'permission', label: 'Permissions', icon: '🔒' },
  { id: 'keybindings', label: 'Keybindings', icon: '⌨️' },
  { id: 'mcp', label: 'MCP Tools', icon: '🔌' },
  { id: 'prompts', label: 'Prompts', icon: '📝' },
];

/**
 * SettingsPanel — 图形化设置界面。
 *
 * Tab:
 * 1. Model — 模型选择下拉框
 * 2. Theme — 主题切换（亮/暗/系统）
 * 3. Permissions — 权限模式选择
 * 4. Keybindings — 快捷键编辑
 *
 */
export function SettingsPanel() {
  const [activeTab, setActiveTab] = useState<SettingsTab>('model');

  return (
    <div className="settings-panel flex flex-col h-full min-w-0">
      {/* Tab 导航 */}
      <div className="settings-tabs flex shrink-0 overflow-x-auto border-b border-hairline">
        {TABS.map((tab) => (
          <button
            key={tab.id}
            className={`panel-control settings-tab shrink-0 whitespace-nowrap px-4 py-2 text-sm font-medium transition-interactive duration-fast
              focus-visible:outline-hidden focus-visible:ring-[3px] focus-visible:ring-accent2-ring
              ${activeTab === tab.id
                ? 'border-b-2 border-accent2 text-accent2-ink dark:text-accent2-ink'
                : 'text-t3 hover:text-t1'
              }`}
            onClick={() => setActiveTab(tab.id)}
          >
            <span className="mr-1">{tab.icon}</span>
            {tab.label}
          </button>
        ))}
      </div>

      {/* Tab 内容 */}
      <div className="settings-content flex-1 overflow-y-auto p-4">
        {activeTab === 'model' && <ModelPicker />}
        {activeTab === 'theme' && <ThemePicker />}
        {activeTab === 'permission' && <PermissionModePicker />}
        {activeTab === 'keybindings' && <KeybindingsEditor />}
        {activeTab === 'mcp' && <McpCapabilityPanel />}
        {activeTab === 'prompts' && <PromptsTab />}
      </div>
    </div>
  );
}

/** 模型选择下拉框 */
function ModelPicker() {
  const { models, loading, error, fetchModels } = useModelStore();
  const model = useSessionStore(state => state.model);
  const { disabled, disabledReason, selectModel } = useSessionModelSelection();

  return (
    <div className="space-y-4">
      <h3 className=" text-base font-semibold">Model Selection</h3>
      <select
        aria-label="Model Selection"
        value={model ?? ''}
        disabled={disabled}
        title={disabledReason}
        onChange={(e) => selectModel(e.target.value)}
        className="panel-control w-full p-2 border border-hairline rounded-xl bg-sunken2 shadow-well text-t1
                   transition-surface duration-fast
                   focus-visible:outline-hidden focus-visible:ring-[3px] focus-visible:ring-accent2-ring"
      >
        {!models.some(m => m.id === model) && (
          <option value={model ?? ''} disabled>{model || (loading ? '模型加载中…' : '请选择模型')}</option>
        )}
        {models.map((m) => (
          <option key={m.id} value={m.id}>
            {m.displayName}
          </option>
        ))}
      </select>
      {error && !loading && <button type="button" onClick={() => void fetchModels()}>重新加载模型</button>}
    </div>
  );
}

/** 权限模式选择 */
function PermissionModePicker() {
  const { permissionMode, selectMode, pending, disabled, message } = useSessionPermissionSelection();
  const modes = PERMISSION_MODES.map(id => ({
    id, name: getPermissionModeLabel(id), description: getPermissionModeDescription(id),
  }));

  return (
    <div className="space-y-4">
      <h3 className=" text-base font-semibold">权限</h3>
      {(pending || message) && <p role="status">{pending ? '正在切换' : message}</p>}
      {modes.map((m) => (
        <label
          key={m.id}
          className={`flex items-center p-3 rounded-xl border cursor-pointer transition-interactive duration-fast
            ${permissionMode === m.id
              ? 'border-accent2 bg-accent2-soft'
              : 'border-hairline hover:bg-hover2'
            }`}
        >
          <input
            type="radio"
            name="permission-mode"
            value={m.id}
            checked={permissionMode === m.id}
            disabled={disabled}
            onChange={() => selectMode(m.id)}
            className="mr-3 accent-accent2"
          />
          <div>
            <div className="font-medium">{m.name}</div>
            <div className="text-sm text-t3">{m.description}</div>
          </div>
        </label>
      ))}
    </div>
  );
}

export default SettingsPanel;
