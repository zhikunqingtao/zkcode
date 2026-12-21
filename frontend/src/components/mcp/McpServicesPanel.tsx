import { useEffect, useMemo, useState } from 'react';
import { Button } from '@/components/ui/Button';
import { useMcpCapabilityStore, type McpCapabilityDefinition } from '@/store/mcpCapabilityStore';
import { domainLabel, matchesTool, serviceKey, serviceStatusLabel, toolLabel } from './capabilityCatalog';
import { useMcpServiceStore } from '@/store/mcpServiceStore';
import { McpServiceOAuth } from './McpServiceOAuth';

export function McpServicesPanel() {
    const { services, loading, changing, error, fetchServices, setEnabled } = useMcpServiceStore();
    useEffect(() => { void fetchServices(); }, [fetchServices]);
    // The default tools tab loads the catalog. Keep registered preferences
    // separate from the permission-filtered live tool list on this tab.
    const { capabilities, loading: readingCatalog, changing: changingTool, error: catalogError, loadCapabilities } = useMcpCapabilityStore();
    const registered = useMemo(() => {
        const grouped = new Map<string, McpCapabilityDefinition[]>();
        for (const cap of capabilities) {
            const key = serviceKey(cap);
            if (!grouped.has(key)) grouped.set(key, []);
            grouped.get(key)!.push(cap);
        }
        return grouped;
    }, [capabilities]);
    const [search, setSearch] = useState('');
    const query = search.trim().toLowerCase();
    const visible = services.filter(service =>
        [service.name, service.transport, service.scope, service.status, serviceStatusLabel(service.status)]
            .some(value => value.toLowerCase().includes(query))
        || registered.get(service.name)?.some(cap => matchesTool(cap, query))
        || service.tools?.some(tool => tool.name.toLowerCase().includes(query)
            || tool.description?.toLowerCase().includes(query)));
    return <section className="space-y-4" aria-label="MCP 服务">
        <div className="flex items-center justify-between gap-3">
            <p className="text-sm text-t2">服务开关影响所有项目。关闭服务会断开本地连接并阻止新调用，保留各工具的启用设置。</p>
            <Button size="sm" className="shrink-0" disabled={loading || changing !== null || readingCatalog || changingTool !== null}
                onClick={() => { void fetchServices(); void loadCapabilities(); }}>刷新</Button>
        </div>
        <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="text-sm text-t2">{services.length} 个服务 · {services.filter(item => item.enabled).length} 个已启用</span>
            <input type="search" value={search} onChange={event => setSearch(event.target.value)}
                aria-label="搜索服务或工具" placeholder="搜索服务或工具"
                className="w-full rounded-[10px] border border-hairline bg-sunken2 px-3 py-2 text-sm text-t1 max-md:min-h-11 md:w-72" />
        </div>
        {error && <p role="alert" className="text-sm text-red-600">{error}</p>}
        {catalogError && <p role="status" className="text-sm text-t2">{catalogError}</p>}
        {loading && <p role="status">正在读取服务状态…</p>}
        {!loading && services.length === 0 && !error && <p className="text-sm text-t2">尚未配置 MCP 服务。可在 MCP 配置文件或工具目录中添加服务。</p>}
        {!loading && services.length > 0 && !visible.length && <p className="text-sm text-t2">没有匹配的服务或工具。</p>}
        <ul className="space-y-2">{visible.map(service => <li key={service.name} className="flex items-center justify-between gap-3 rounded-lg border border-hairline p-3">
            <div className="min-w-0 flex-1">
                <h3 className="break-all font-medium">{service.name}</h3>
                <p className="text-sm text-t2">{service.transport} · {serviceStatusLabel(service.status)} · {service.toolCount} 个可调用工具</p>
                {registered.has(service.name) && <details className="mt-1 text-sm" key={query ? 'registered-search' : 'registered'} open={query !== ''}>
                    <summary className="cursor-pointer py-1 text-accent2-ink">登记工具（{registered.get(service.name)?.length}）</summary>
                    <ul className="space-y-1 py-1">{registered.get(service.name)?.map(cap =>
                        <li key={cap.id} className="break-all rounded bg-sunken2 px-2 py-1 text-t1">
                            {toolLabel(cap)} · {domainLabel(cap.domain)} · {cap.enabled ? '开关开启' : '开关关闭'}
                            {cap.toolName && <code className="ml-2">{cap.toolName}</code>}
                            {cap.briefDescription && <p className="text-t2">{cap.briefDescription}</p>}
                        </li>)}</ul>
                </details>}
                {!!service.tools?.length && <details className="mt-1 text-sm" key={query ? 'search' : 'browse'} open={query !== ''}>
                    <summary className="cursor-pointer py-1 text-accent2-ink">可调用工具</summary>
                    <ul className="space-y-1 py-1">{service.tools.map(tool =>
                        <li key={tool.name} className="break-all rounded bg-sunken2 px-2 py-1 text-t1">
                            <code>{tool.name}</code>
                            {tool.description && <p className="text-t2">{tool.description}</p>}
                        </li>)}</ul>
                </details>}
                {['HTTP', 'SSE', 'SSE_IDE'].includes(service.transport) && <McpServiceOAuth name={service.name} enabled={service.enabled} />}
            </div>
            <Button size="sm" role="switch" aria-checked={service.enabled} aria-label={`${service.name} 服务`} disabled={changing !== null || loading || changingTool !== null}
                className="shrink-0" onClick={() => void setEnabled(service.name, !service.enabled)}>
                {changing === service.name ? '保存中…' : service.enabled ? '已启用' : '已关闭'}
            </Button>
        </li>)}</ul>
    </section>;
}
