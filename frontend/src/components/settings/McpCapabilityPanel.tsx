import { useEffect, useState } from 'react';
import { Button } from '@/components/ui/Button';
import { Dialog } from '@/components/ui/Dialog';
import { useMcpCapabilityStore, type McpCapabilityDefinition } from '@/store/mcpCapabilityStore';
import { useMcpServiceStore, type McpService } from '@/store/mcpServiceStore';
import { domainLabel, matchesTool, serviceKey, serviceStatusLabel, toolLabel } from '../mcp/capabilityCatalog';

export function McpCapabilityPanel() {
  const {
    capabilities, domains, activeDomain, loading, changing, error, total, enabledCount,
    loadCapabilities, setActiveDomain,
  } = useMcpCapabilityStore();
  const { services, fetchServices, error: serviceError, loading: readingServices } = useMcpServiceStore();
  const [editing, setEditing] = useState<McpCapabilityDefinition | null>(null);
  const [search, setSearch] = useState('');
  const query = search.trim().toLowerCase();

  useEffect(() => {
    void loadCapabilities();
    void fetchServices();
  }, [loadCapabilities, fetchServices]);

  const byName = new Map(services.map(service => [service.name, service]));
  const visible = capabilities.filter(cap => {
    if (activeDomain && activeDomain !== cap.domain) return false;
    return !query || matchesTool(cap, query) || byName.get(serviceKey(cap))?.name.toLowerCase().includes(query);
  });

  return (
    <section aria-label="MCP 工具管理" className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div>
          <h3 className="text-base font-semibold">MCP 工具管理</h3>
          <p className="text-sm text-t3 mt-1">已登记 {total} 个工具，开关开启 {enabledCount} 个。实际可用范围取决于服务连接和权限。</p>
        </div>
        <Button size="sm" className="disabled:opacity-100 disabled:text-t2 disabled:bg-sunken2"
          disabled={loading || readingServices || changing !== null}
          onClick={() => { void loadCapabilities(); void fetchServices(); }}>刷新</Button>
      </div>

      <input type="search" value={search} onChange={event => setSearch(event.target.value)}
        aria-label="搜索已登记工具" placeholder="搜索工具名、服务、领域或描述"
        className="w-full rounded-xl border border-hairline bg-sunken2 px-3 py-2 text-sm text-t1 max-md:min-h-11" />
      <div className="flex flex-wrap gap-2">
        {[null, ...domains].map(domain => (
          <Button size="sm" key={domain ?? ''} aria-pressed={activeDomain === domain}
            className="rounded-full" variant={activeDomain === domain ? 'primary' : 'secondary'}
            onClick={() => setActiveDomain(domain)}
          >{domain ? domainLabel(domain) : '全部'}</Button>
        ))}
      </div>

      {error && !editing && <p role="alert" className="text-sm text-err">{error}</p>}
      {serviceError && <p role="status" className="text-sm text-t2">服务状态读取失败，请刷新后核对。</p>}
      {loading ? (
        <div role="status" className="text-center text-t3 py-8">加载中…</div>
      ) : (
        <div className="space-y-3 max-h-[60vh] overflow-y-auto">
          {visible.map(cap => (
            <CapabilityCard key={cap.id} capability={cap}
              service={!serviceError && !readingServices ? byName.get(serviceKey(cap)) : undefined}
              onEdit={() => setEditing(cap)} />
          ))}
          {!error && !visible.length && (
            <div className="text-center text-t3 py-8">{total ? '没有匹配的已登记工具' : '尚未登记工具'}</div>
          )}
        </div>
      )}
      {editing && <EditDialog capability={editing} onClose={() => setEditing(null)} />}
    </section>
  );
}

function CapabilityCard({ capability: cap, service, onEdit }: {
  capability: McpCapabilityDefinition;
  service?: McpService;
  onEdit: () => void;
}) {
  const testResult = useMcpCapabilityStore(s => s.testResults[cap.id]);
  const changing = useMcpCapabilityStore(s => s.changing);
  const serviceBusy = useMcpServiceStore(state => state.loading || state.changing !== null);
  const busy = changing !== null || serviceBusy;
  const toggle = async () => {
    await useMcpCapabilityStore.getState().toggleCapability(cap.id, !cap.enabled);
    await useMcpServiceStore.getState().fetchServices();
  };
  return (
    <article aria-label={toolLabel(cap)}
      className={cap.enabled ? 'p-4 rounded-2xl border border-accent2 bg-accent2-soft' : 'p-4 rounded-2xl border border-hairline'}>
      <div className="flex items-start justify-between">
        <div className="flex-1 min-w-0">
          <div className="flex flex-wrap items-center gap-2">
            <span className="font-medium text-sm break-all">{toolLabel(cap)}</span>
            <span className="text-[13px] px-2 py-0.5 rounded bg-surface2 text-t3">{domainLabel(cap.domain)}</span>
          </div>
          <p className="text-[13px] text-t3 mt-1 line-clamp-2">{cap.briefDescription || cap.description}</p>
          <div className="flex flex-wrap items-center gap-3 mt-2 text-[13px] text-t3 break-all">
            <span>{cap.timeoutMs > 0 ? '超时 ' + cap.timeoutMs / 1000 + ' 秒' : '默认超时'}</span>
            <span>{cap.transportType ?? 'SSE'}</span>
            {cap.toolName && <code>{cap.toolName}</code>}
            <span>{service ? service.name + ' · 服务' + serviceStatusLabel(service.status) : '服务状态待核对'}</span>
          </div>
        </div>
        <Button size="sm" role="switch" aria-label={toolLabel(cap) + ' 工具'} aria-checked={cap.enabled}
          disabled={busy} onClick={() => void toggle()} className="shrink-0 ml-2">
          {changing === cap.id ? '处理中…' : cap.enabled ? '已开启' : '已关闭'}
        </Button>
      </div>
      <div className="flex flex-wrap items-center gap-2 mt-3">
        <Button size="sm" disabled={busy} onClick={onEdit}>编辑</Button>
        <Button size="sm" disabled={busy || service?.enabled === false}
          onClick={() => void useMcpCapabilityStore.getState().testCapability(cap.id)}>测试连接</Button>
        {testResult && <span role="status" className="text-[13px] text-t2">
          {{ reachable: '服务可达', unreachable: '服务不可达', error: '未能确认服务连接，请核对服务和配置' }[testResult.status]}
        </span>}
      </div>
    </article>
  );
}

type EditableFields = Pick<McpCapabilityDefinition, 'name' | 'description' | 'briefDescription' | 'url' | 'apiKeyConfig'>;

function EditDialog({ capability, onClose }: { capability: McpCapabilityDefinition; onClose: () => void }) {
  const { updateCapability, changing, error, capabilities, loadCapabilities, loading } = useMcpCapabilityStore();
  const latest = capabilities.find(item => item.id === capability.id);
  const [edits, setEdits] = useState<Partial<EditableFields>>({});
  const formData = { ...(latest ?? capability), ...edits };
  const [timeoutMs, setTimeoutMs] = useState<string>();
  const [submitted, setSubmitted] = useState(false);
  const busy = changing !== null || loading;
  const save = async () => {
    if (!latest || busy) return;
    setSubmitted(true);
    const ok = await updateCapability(capability.id, {
      ...formData, timeoutMs: timeoutMs === undefined ? latest.timeoutMs : Number(timeoutMs),
    });
    void useMcpServiceStore.getState().fetchServices();
    if (ok) onClose();
  };

  return (
    <Dialog open title="编辑 MCP 工具" className="max-w-lg max-h-[80vh] overflow-y-auto"
      showClose={!busy} onClose={() => { if (!busy) onClose(); }}>
      <form className="p-6" onSubmit={event => { event.preventDefault(); void save(); }}>
        <fieldset disabled={busy} className="space-y-3">
          <Field label="名称" value={formData.name}
            onChange={name => setEdits({ ...edits, name })} />
          <Field label="描述" value={formData.description} multiline
            onChange={description => setEdits({ ...edits, description })} />
          <Field label="简要描述" value={formData.briefDescription}
            onChange={briefDescription => setEdits({ ...edits, briefDescription })} />
          <Field label="Server URL" value={formData.url} type="url"
            onChange={url => setEdits({ ...edits, url })} />
          <Field label="超时（毫秒，0 使用默认值）" value={timeoutMs ?? String(formData.timeoutMs)} type="number" onChange={setTimeoutMs} />
          <Field label="API Key Config" value={formData.apiKeyConfig}
            onChange={apiKeyConfig => setEdits({ ...edits, apiKeyConfig })} />
          <p className="text-[13px] text-t3">此目录仅支持 dashscope.aliyuncs.com 的 HTTPS 或 WSS 地址。密钥配置名请留空或填写 llm.providers.dashscope.api-key。自定义服务请使用 mcp.json。</p>
          {submitted && error && <p role="alert" className="text-sm text-err">{error}</p>}
          {!latest && !busy && <Button size="sm" onClick={() => void loadCapabilities()}>重新读取目录</Button>}
          <div className="flex justify-end gap-2 mt-6">
            <Button size="sm" onClick={onClose}>取消</Button>
            <Button type="submit" variant="primary" disabled={!latest}>{busy ? '保存中…' : '保存'}</Button>
          </div>
        </fieldset>
      </form>
    </Dialog>
  );
}

function Field({ label, value = '', onChange, multiline, type = 'text' }: {
  label: string; value?: string; onChange: (v: string) => void; multiline?: boolean; type?: 'text' | 'url' | 'number';
}) {
  const className = 'block mt-1 w-full p-2 text-sm border border-hairline rounded-xl bg-sunken2 shadow-well text-t1 focus-visible:outline-none focus-visible:ring-[3px] focus-visible:ring-accent2-ring';
  return (
    <label className="block text-[13px] font-medium text-t3">
      {label}
      {multiline
        ? <textarea value={value} onChange={e => onChange(e.target.value)} className={className} rows={3} />
        : <input type={type} required={type !== 'text'} value={value} onChange={e => onChange(e.target.value)}
            {...(type === 'number' ? { min: 0, max: Number.MAX_SAFE_INTEGER, step: 1 } : {})} className={className} />}
    </label>
  );
}
