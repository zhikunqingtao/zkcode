/**
 * 更新 Activity 的 decision 字段
 */
export async function updateActivityDecision(id: string, decision: 'approved' | 'rejected', sessionId: string): Promise<void> {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15_000);
  try {
    const response = await fetch(`/api/sessions/${encodeURIComponent(sessionId)}/activities/${encodeURIComponent(id)}/decision`, {
      method: 'PUT', headers: { 'Content-Type': 'application/json', 'X-Session-Id': sessionId },
      body: JSON.stringify({ decision }), signal: controller.signal,
    });
    if (!response.ok) throw new Error(`保存失败（HTTP ${response.status}）`);
    const result = await response.json();
    if (result.id !== id || result.sessionId !== sessionId || result.decision !== decision) {
      throw new Error('服务端确认与当前操作不一致');
    }
  } finally { clearTimeout(timeout); }
}

/** Explicit user action. Checks use the Run's workspace and the existing Bash admission path. */
export async function runActivityChecks(sessionId: string, runId: string) {
  const response = await fetch('/api/verify/run-checks', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-Session-Id': sessionId },
    body: JSON.stringify({ runId, checks: [
      { kind: 'typecheck', timeout_ms: 60000 },
      { kind: 'lint', timeout_ms: 60000 },
    ], failFast: false }),
    signal: AbortSignal.timeout(150000),
  });
  if (!response.ok) {
    const code = (await response.json().catch(() => null))?.code;
    const messages: Record<string, string> = {
      VERIFY_BASH_UNAVAILABLE: '此任务的工具范围不允许执行 Bash 检查。',
      VERIFY_ADMISSION_DENIED: '检查未获授权，请核对运行记录。',
      VERIFY_ADMISSION_UNCONFIRMED: '授权状态未确认，请先核对运行记录。',
      VERIFY_OBSERVATION_INCOMPLETE: '检查缺少完整回执，请先核对运行记录。',
      EPHEMERAL_RUN_SCOPE_REQUIRED: '临时任务的执行环境已不可用。',
    };
    throw new Error(typeof code === 'string' && Object.hasOwn(messages, code)
      ? messages[code] : `检查未确认（HTTP ${response.status}），请先核对运行记录`);
  }
  const { report, evidence } = await response.json();
  const checks = report?.checks;
  const outcomes = ['pass', 'fail', 'skip'];
  if (evidence?.sessionId !== sessionId || evidence?.runId !== runId || !evidence.bundleId
      || evidence.kind !== 'engineering_verification' || !Array.isArray(checks) || checks.length !== 2
      || checks.some((check, i) => check?.kind !== ['typecheck', 'lint'][i] || !outcomes.includes(check.status))) {
    throw new Error('检查回执不完整或归属不符');
  }
  const failed = checks.some(check => check.status === 'fail');
  const passed = checks.some(check => check.status === 'pass');
  const skipped = checks.some(check => check.status === 'skip');
  const status = failed ? 'fail' : passed ? 'pass' : 'skip';
  // A changed baseline supersedes any verdict. An unavailable baseline
  // downgrades only a passing report (verify.rs, evidence_for_report).
  const verdicts = {
    pass: ['verified', 'inconclusive', 'stale'],
    fail: ['failed', 'stale'],
    skip: ['unavailable', 'stale'],
  };
  if (report.status !== status || !verdicts[status].includes(evidence.verdict)) {
    throw new Error('检查结论与明细不一致');
  }
  const note = evidence.verdict === 'stale' ? '检查期间工作区发生变化，证据已过期。'
    : evidence.verdict === 'inconclusive' ? '无法获取工作区基线，验证结论不确定。' : '';
  const label = (status: string) => status === 'pass' ? '通过' : status === 'fail' ? '失败' : '跳过';
  return {
    summary: `${note}类型检查${label(checks[0].status)}，静态检查${label(checks[1].status)}`,
    verificationStatus: failed ? 'has_error' : !passed ? 'skipped'
      : skipped || evidence.verdict !== 'verified' ? 'has_warning' : 'all_pass',
    bundleId: String(evidence.bundleId),
  };
}
