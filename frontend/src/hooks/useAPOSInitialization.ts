/**
 * useAPOSInitialization — APOS 数据流转链路初始化 Hook
 *
 * 职责:
 * 1. 监听 messageStore 工具调用完成 → 聚合为 ActivityData
 * 2. 关联 insightStore assessment → activityStore insight
 */

import { useEffect, useRef } from 'react';
import { useActivityStore } from '@/store/activityStore';
import { useMessageStore } from '@/store/messageStore';
import { useInsightStore } from '@/store/insightStore';
import { useSessionStore } from '@/store/sessionStore';
import type { ToolCallState, ToolResult } from '@/types';
import type { ActivityData, FileChange, OperationType, Signal, RiskLevel } from '@/types/apos';
import { activityKey } from '@/types/apos';

// A transport interruption, approval request or recovered input alone cannot
// establish an executed operation. Apply the same rule to both backfill paths.
function hasToolReceipt(call: ToolCallState): call is ToolCallState & { result: ToolResult } {
  return (call.status === 'completed' || call.status === 'error') && !!call.result
    && !(call.result.metadata?.errorCode === 'MODEL_RESPONSE_INTERRUPTED'
      && call.result.metadata.executionStatus === 'unknown');
}

// Paths in these calls describe the read scope, never a write target.
const READ_TOOLS = new Set(['Read', 'Glob', 'Grep', 'LS', 'GitStatus', 'GitDiff', 'GitLog', 'GitBlame', 'GitShow', 'CodeIntel', 'LSP']);

/**
 * 从工具名称推断 OperationType
 */
function inferOperationType(toolName: string, input: unknown): OperationType {
  const name = toolName.toLowerCase();
  if (READ_TOOLS.has(toolName)) return 'unknown';
  // 精确匹配常见工具名
  if (name === 'edit' || name === 'multiedit' || name === 'multi_edit') return 'file_edit';
  if (name === 'write' || name === 'create') return 'file_create';
  if (name === 'bash' || name === 'terminal' || name === 'execute' || name === 'run') return 'command_execute';
  if (name === 'delete' || name === 'rm') return 'delete';
  if (name === 'read' || name === 'search' || name === 'grep' || name === 'find') return 'unknown';
  if (name === 'test' || name === 'vitest' || name === 'jest') return 'test_run';
  if (name === 'gitcommit' || name === 'commit') return 'git_commit';
  // 模糊匹配
  if (name.includes('edit') || name.includes('write') || name.includes('patch')) return 'file_edit';
  if (name.includes('create') || name.includes('new') || name.includes('touch')) return 'file_create';
  if (name.includes('delete') || name.includes('remove')) return 'delete';
  if (name.includes('bash') || name.includes('exec') || name.includes('command') || name.includes('terminal') || name.includes('shell')) return 'command_execute';
  if (name.includes('test')) return 'test_run';
  if (name.includes('install') || name.includes('dep') || name.includes('npm') || name.includes('yarn') || name.includes('pnpm')) return 'dependency';
  if (name.includes('config') || name.includes('env') || name.includes('setting')) return 'config_change';
  if (name.includes('refactor') || name.includes('rename') || name.includes('move')) return 'refactor';
  // 根据 input 内容进一步推断
  if (input && typeof input === 'object') {
    const inp = input as Record<string, unknown>;
    if (inp.command && typeof inp.command === 'string') return 'command_execute';
  }
  return 'unknown';
}

/**
 * 从工具调用的 input 生成有意义的摘要
 */
function generateActivitySummary(toolName: string, input: unknown, operationType: OperationType): string {
  if (!input || typeof input !== 'object') return toolName;
  const inp = input as Record<string, unknown>;

  // 提取文件路径的短名
  const shortenPath = (p: string): string => {
    const parts = p.split('/');
    return parts.length > 2 ? `.../${parts.slice(-2).join('/')}` : p;
  };

  const name = toolName.toLowerCase();

  // Edit / MultiEdit / Write
  if (name === 'edit' || name === 'multiedit' || name === 'multi_edit' || name === 'write' || name === 'create') {
    const filePath = (inp.file_path || inp.filePath || inp.path) as string | undefined;
    if (typeof filePath === 'string' && filePath) {
      const verb = name === 'write' ? '写入' : name === 'create' ? '创建' : '编辑';
      return `${verb} ${shortenPath(filePath)}`;
    }
  }

  // Delete
  if (name === 'delete' || name === 'rm') {
    const filePath = (inp.file_path || inp.filePath || inp.path) as string | undefined;
    if (typeof filePath === 'string' && filePath) return `删除 ${shortenPath(filePath)}`;
  }

  // Read
  if (name === 'read') {
    const filePath = (inp.file_path || inp.filePath || inp.path) as string | undefined;
    if (typeof filePath === 'string' && filePath) return `读取 ${shortenPath(filePath)}`;
  }

  // Bash / Terminal
  if (name === 'bash' || name === 'terminal' || name === 'execute' || name === 'run') {
    const cmd = (inp.command || inp.cmd) as string | undefined;
    if (typeof cmd === 'string' && cmd) {
      const shortCmd = cmd.length > 60 ? cmd.slice(0, 57) + '...' : cmd;
      return `执行 ${shortCmd}`;
    }
  }

  // Search / Grep
  if (name === 'search' || name === 'grep' || name === 'find') {
    const pattern = (inp.pattern || inp.query || inp.regex) as string | undefined;
    const dir = (inp.directory || inp.path || inp.dir) as string | undefined;
    if (typeof pattern === 'string' && pattern) {
      return typeof dir === 'string' && dir ? `搜索 "${pattern}" in ${shortenPath(dir)}` : `搜索 "${pattern}"`;
    }
  }

  // Git
  if (name === 'git' || name === 'commit') {
    const msg = (inp.message || inp.msg) as string | undefined;
    if (typeof msg === 'string' && msg) return `Git: ${msg.length > 50 ? msg.slice(0, 47) + '...' : msg}`;
  }

  // Fallback: 用 operationType 生成中文描述
  const typeLabels: Record<OperationType, string> = {
    file_edit: '文件编辑',
    file_create: '文件创建',
    command_execute: '命令执行',
    test_run: '测试运行',
    git_commit: 'Git 提交',
    refactor: '代码重构',
    dependency: '依赖管理',
    config_change: '配置变更',
    delete: '文件删除',
    unknown: toolName,
  };
  return typeLabels[operationType] || toolName;
}

/** 来自写入参数的预览。读路径、命令文本和未知工具参数均不能证明修改了文件。 */
function extractChangedFiles(toolName: string, input: unknown): FileChange[] {
  const files: FileChange[] = [];

  // 防御: input 为 null/undefined
  if (!input || !['file_edit', 'file_create', 'delete'].includes(inferOperationType(toolName, input))) {
    return files;
  }

  // 防御: input 可能是 JSON 字符串（后端序列化异常时）
  let parsedInput = input;
  if (typeof input === 'string') {
    try {
      parsedInput = JSON.parse(input);
    } catch {
      return files;
    }
  }

  if (!parsedInput || typeof parsedInput !== 'object' || Array.isArray(parsedInput)) {
    return files;
  }

  const inp = parsedInput as Record<string, unknown>;
  const toolLower = toolName.toLowerCase();

  // 单文件操作: file_path / filePath / path / filename
  const filePath = (inp.file_path || inp.filePath || inp.path || inp.filename) as string | undefined;
  if (filePath && typeof filePath === 'string') {
    let changeType: 'added' | 'modified' | 'deleted' = 'modified';
    // Write 工具 = 创建/覆盖文件
    if (toolLower === 'write' || toolLower.includes('create') || toolLower.includes('write_to') || toolLower.includes('new') || toolLower.includes('touch')) {
      changeType = 'added';
    } else if (toolLower.includes('delete') || toolLower.includes('remove') || toolLower === 'rm') {
      changeType = 'deleted';
    }
    // str_replace_editor with command='create' → 'added'
    if (toolLower === 'str_replace_editor' || toolLower === 'str_replace') {
      const cmd = inp.command as string | undefined;
      if (cmd === 'create') changeType = 'added';
    }

    // 从 input 内容中估算行数统计
    let additions = 0;
    let deletions = 0;

    if (changeType === 'added') {
      // 创建文件：整体内容为 additions
      const content = (inp.content || inp.file_text || inp.new_str || inp.text) as string | undefined;
      if (typeof content === 'string' && content.length > 0) {
        additions = content.split('\n').length;
      }
    } else if (changeType === 'modified') {
      // 编辑文件：从 new_str/old_str 或 replacements 中估算
      const newStr = (inp.new_str || inp.new_string || inp.insert_text) as string | undefined;
      const oldStr = (inp.old_str || inp.old_string) as string | undefined;
      if (typeof newStr === 'string') {
        additions = newStr.split('\n').length;
      }
      if (typeof oldStr === 'string') {
        deletions = oldStr.split('\n').length;
      }
      // replacements 数组的情况
      if (inp.replacements && Array.isArray(inp.replacements)) {
        let totalAdd = 0, totalDel = 0;
        (inp.replacements as Record<string, unknown>[]).forEach((r) => {
          if (!r || typeof r !== 'object') return;
          const ns = (r.new_text || r.new_str) as string | undefined;
          const os = (r.original_text || r.old_str || r.old_text) as string | undefined;
          if (typeof ns === 'string') totalAdd += ns.split('\n').length;
          if (typeof os === 'string') totalDel += os.split('\n').length;
        });
        if (totalAdd > 0 || totalDel > 0) {
          additions = totalAdd;
          deletions = totalDel;
        }
      }
    } else if (changeType === 'deleted') {
      // 删除文件：无法知道原文件行数，保留 0
      deletions = 0;
    }

    // 提取 diff 内容用于 L3 展示
    let diffContent: string | undefined;
    if (changeType === 'added') {
      const content = (inp.content || inp.file_text || inp.new_str || inp.text) as string | undefined;
      if (typeof content === 'string' && content.length > 0) {
        // 新增文件：全部行标记为 +
        diffContent = content.split('\n').map(line => `+ ${line}`).join('\n');
      }
    } else if (changeType === 'modified') {
      const newStr = (inp.new_str || inp.new_string || inp.insert_text) as string | undefined;
      const oldStr = (inp.old_str || inp.old_string) as string | undefined;
      if (typeof oldStr === 'string' && typeof newStr === 'string') {
        // 修改文件：显示 old → new diff
        const oldLines = oldStr.split('\n').map(line => `- ${line}`);
        const newLines = newStr.split('\n').map(line => `+ ${line}`);
        diffContent = [...oldLines, ...newLines].join('\n');
      } else if (typeof newStr === 'string') {
        diffContent = newStr.split('\n').map(line => `+ ${line}`).join('\n');
      }
      // replacements 数组
      if (!diffContent && inp.replacements && Array.isArray(inp.replacements)) {
        const diffLines: string[] = [];
        (inp.replacements as Record<string, unknown>[]).forEach((r) => {
          if (!r || typeof r !== 'object') return;
          const os = (r.original_text || r.old_str || r.old_text) as string | undefined;
          const ns = (r.new_text || r.new_str) as string | undefined;
          if (typeof os === 'string') {
            os.split('\n').forEach(line => diffLines.push(`- ${line}`));
          }
          if (typeof ns === 'string') {
            ns.split('\n').forEach(line => diffLines.push(`+ ${line}`));
          }
        });
        if (diffLines.length > 0) diffContent = diffLines.join('\n');
      }
    }

    files.push({ filePath, additions, deletions, changeType, diffContent });
  }

  // MultiEdit / batch 操作
  if (inp.files && Array.isArray(inp.files)) {
    (inp.files as unknown[]).forEach((f) => {
      const fp = typeof f === 'string' ? f : ((f as Record<string, unknown>)?.file_path || (f as Record<string, unknown>)?.filePath || (f as Record<string, unknown>)?.path) as string | undefined;
      if (fp && typeof fp === 'string') {
        files.push({ filePath: fp, additions: 0, deletions: 0, changeType: 'modified' });
      }
    });
  }

  return files;
}

/**
 * 从 Signal 推断 RiskLevel
 */
function signalToRiskLevel(signal: Signal): RiskLevel {
  switch (signal) {
    case 'auto_approve': return 'safe';
    case 'review_recommended': return 'review';
    case 'manual_required': return 'warning';
    case 'blocked': return 'danger';
  }
}

function toolIdentity(call: ToolCallState, fallback: string) {
  const runId = /^(?:sourceRun|run):(.+)$/.exec(call.runtimePartitionKey ?? '')?.[1];
  return { id: activityKey(runId, call.toolUseId ?? fallback), runId };
}

export function useAPOSInitialization(): void {
  const processedToolCallsRef = useRef<Set<string>>(new Set());
  const processedAssessmentsRef = useRef<Set<string>>(new Set());
  useEffect(() => useSessionStore.subscribe((current, previous) => {
    if (current.sessionId === previous.sessionId) return;
    processedToolCallsRef.current.clear();
    processedAssessmentsRef.current.clear();
  }), []);

  // 职责 1: 监听 messageStore 工具调用完成
  useEffect(() => {
    const unsubscribe = useMessageStore.subscribe(
      (state) => state.activeToolCalls,
      (activeToolCalls) => {
        const { addActivity } = useActivityStore.getState();

        activeToolCalls.forEach((toolCall, key) => {
          const { id: toolUseId, runId } = toolIdentity(toolCall, key);
          if (useActivityStore.getState().activities.get(toolUseId)?.invocationId) return;
          if (hasToolReceipt(toolCall) && !processedToolCallsRef.current.has(toolUseId)) {
            processedToolCallsRef.current.add(toolUseId);

            const operationType = inferOperationType(toolCall.toolName, toolCall.input);
            const summary = generateActivitySummary(toolCall.toolName, toolCall.input, operationType);

            // 从 input 中提取文件变更信息
            // 权限被拒绝的工具不应显示 changedFiles（文件实际未被修改）
            const isDenied = useActivityStore.getState().isToolUseDenied(toolUseId);
            const failed = toolCall.status === 'error' || toolCall.result.isError || isDenied;
            const changedFiles = failed ? [] : extractChangedFiles(toolCall.toolName, toolCall.input);
            const knownRead = READ_TOOLS.has(toolCall.toolName);
            const defaultSignal: Signal = failed ? 'manual_required' : knownRead ? 'auto_approve' : 'review_recommended';

            const activity: ActivityData = {
              id: toolUseId,
              runId,
              toolName: toolCall.toolName,
              sessionId: useSessionStore.getState().sessionId || undefined,
              operationType,
              summary,
              status: failed ? 'error' : 'completed',
              timestamp: toolCall.startTime,
              duration: toolCall.duration,
              fileCount: changedFiles.length,
              changedFiles,
              ...(toolCall.result && {
                toolResult: {
                  content: toolCall.result.content,
                  isError: toolCall.result.isError,
                  metadata: toolCall.result.metadata,
                },
              }),
              insight: {
                signal: defaultSignal,
                riskLevel: signalToRiskLevel(defaultSignal),
                summary: failed ? '未成功执行，请核对回执' : knownRead ? '只读操作' : '请核对实际结果',
                factors: [],
                suggestions: [],
                verificationStatus: 'skipped',
              },
            };

            addActivity(activity);
          }
        });
      }
    );

    return () => { unsubscribe(); };
  }, []);

  // 职责 2: 关联 insightStore assessment → activityStore insight
  useEffect(() => {
    const unsubscribe = useInsightStore.subscribe(
      (state) => state.assessments,
      (assessments) => {
        const { attachInsight } = useActivityStore.getState();

        assessments.forEach((assessment, operationId) => {
          if (processedAssessmentsRef.current.has(operationId) || useActivityStore.getState().activities.get(operationId)?.invocationId) return;
          processedAssessmentsRef.current.add(operationId);

          // 将 RiskAssessment 转换为 ActivityData['insight'] 格式
          const insight: ActivityData['insight'] = {
            signal: assessment.signal,
            riskLevel: signalToRiskLevel(assessment.signal),
            summary: assessment.reason,
            factors: [],
            suggestions: [],
            verificationStatus: assessment.deterministic.typeCheck.passed &&
              assessment.deterministic.lint.passed &&
              assessment.deterministic.tests.passed
              ? 'all_pass'
              : assessment.deterministic.typeCheck.errorCount > 0 ||
                assessment.deterministic.lint.errorCount > 0 ||
                assessment.deterministic.tests.failedCount > 0
                ? 'has_error'
                : 'has_warning',
          };

          attachInsight(operationId, insight);
        });
      }
    );

    return () => { unsubscribe(); };
  }, []);

  // 职责 3: 订阅 tool_use_input 回溯更新已创建的 Activity
  // 当 dispatch 收到 tool_use_input 消息时，messageStore.activeToolCalls 中对应条目的 input 会被更新。
  // 如果此时该 toolUseId 已经有对应的 Activity（但 changedFiles 为空——说明创建时 input 尚未就绪），
  // 则用新 input 回溯更新该 Activity 的 operationType/summary/changedFiles。
  useEffect(() => {
    const unsubscribe = useMessageStore.subscribe(
      (state) => state.activeToolCalls,
      (activeToolCalls) => {
        const { activities, updateActivity } = useActivityStore.getState();

        activeToolCalls.forEach((toolCall, key) => {
          const { id: toolUseId } = toolIdentity(toolCall, key);
          if (!hasToolReceipt(toolCall) || toolCall.status === 'error' || toolCall.result.isError) return;
          const existing = activities.get(toolUseId);

          // 回溯条件放宽：已有 Activity + (changedFiles 为空 OR summary 为工具名原始值) + input 非空对象
          const inputObj = toolCall.input;
          const hasValidInput = inputObj &&
            typeof inputObj === 'object' &&
            !Array.isArray(inputObj) &&
            Object.keys(inputObj as object).length > 0;
          // 也处理 input 是有效 JSON 字符串的情况
          const hasStringInput = typeof inputObj === 'string' && inputObj.length > 2;

          if (
            existing && !existing.invocationId &&
            existing.changedFiles.length === 0 &&
            (hasValidInput || hasStringInput)
          ) {
            // 权限被拒绝的工具跳过回填（文件实际未被修改）
            if (useActivityStore.getState().isToolUseDenied(toolUseId)) {
              return;
            }
            // 回填更新
            const operationType = inferOperationType(toolCall.toolName, toolCall.input);
            const summary = generateActivitySummary(toolCall.toolName, toolCall.input, operationType);
            const changedFiles = extractChangedFiles(toolCall.toolName, toolCall.input);

            if (changedFiles.length > 0 || summary !== existing.summary) {
              updateActivity(toolUseId, {
                operationType,
                summary,
                changedFiles,
                fileCount: changedFiles.length,
                // 回溯时也保存 toolResult
                ...(toolCall.result && {
                  toolResult: {
                    content: toolCall.result.content,
                    isError: toolCall.result.isError,
                    metadata: toolCall.result.metadata,
                  },
                }),
              });
            }
          }
        });
      }
    );
    return () => { unsubscribe(); };
  }, []);

  // 职责 4: 监听 toolCall result 到达，回填已存在的 Activity 的 toolResult
  // 当 completeToolCall 被调用后，如果 Activity 已创建但 toolResult 尚未存入，则补充
  useEffect(() => {
    const unsubscribe = useMessageStore.subscribe(
      (state) => state.activeToolCalls,
      (activeToolCalls) => {
        const { activities, updateActivity } = useActivityStore.getState();

        activeToolCalls.forEach((toolCall, key) => {
          const { id: toolUseId } = toolIdentity(toolCall, key);
          const existing = activities.get(toolUseId);
          if (
            existing && !existing.invocationId &&
            !existing.toolResult &&
            hasToolReceipt(toolCall)
          ) {
            updateActivity(toolUseId, {
              toolResult: {
                content: toolCall.result.content,
                isError: toolCall.result.isError,
                metadata: toolCall.result.metadata,
              },
            });
          }
        });
      }
    );
    return () => { unsubscribe(); };
  }, []);
}
