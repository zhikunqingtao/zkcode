import type { McpCapabilityDefinition } from '@/store/mcpCapabilityStore';

const domains = new Map(Object.entries({
  configured: '已配置', image_processing: '图像处理', web_search: '网络搜索', map_navigation: '地图导航',
  document_processing: '文档处理', code_analysis: '代码分析', data_analysis: '数据分析',
  communication: '通信协作', media_processing: '媒体处理', knowledge_base: '知识库',
  news: '新闻', legal_research: '法律', company_intelligence: '企业信息', content_safety: '内容安全',
  video_generation: '视频生成', financial_research: '金融', academic_research: '学术',
  product_sourcing: '采购', logistics: '物流', commodity_market: '行情',
  retail_insights: '零售', tourism_insights: '旅游',
}));

export const domainLabel = (domain?: string) => domain ? domains.get(domain) ?? domain : '未分类';
export const toolLabel = (cap: McpCapabilityDefinition) => cap.name || cap.toolName || cap.id;

// Mirrors McpCapabilityDefinition::extract_server_key for joining to the
// observed service directory only. Never render or search an endpoint URL.
export function serviceKey(cap: McpCapabilityDefinition) {
  if (cap.serverKey?.trim()) return cap.serverKey;
  const path = cap.url.replace(/^.*?:\/\/[^/]*/, '').split(/[?#]/, 1)[0];
  return path.split('/').filter(Boolean).at(-2) ?? cap.id;
}

export function matchesTool(cap: McpCapabilityDefinition, query: string) {
  return [cap.id, cap.name, cap.toolName, cap.serverKey, cap.domain, domainLabel(cap.domain),
    cap.briefDescription, cap.description].some(label => label?.toLowerCase().includes(query));
}

const statusLabels = new Map(Object.entries({
  connected: '已连接', disconnected: '未连接', disabled: '已关闭',
  failed: '连接失败', pending: '连接中', degraded: '连接异常', needs_auth: '需要授权',
}));
export const serviceStatusLabel = (status: string) => statusLabels.get(status) ?? '状态未知';
