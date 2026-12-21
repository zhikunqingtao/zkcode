import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { useActivityStore } from './activityStore';
import { useSessionStore } from './sessionStore';
import { activityKey, type ActivityData } from '@/types/apos';

function defer() {
  let resolve!: (response: Response) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<Response>((ok, fail) => { resolve = ok; reject = fail; });
  return { promise, resolve, reject };
}

const store = useActivityStore.getState;
const row = (id: string, runId = 'r'): ActivityData => ({
  id: activityKey(runId, id), runId, invocationId: id, sessionId: 's',
  operationType: 'file_edit', summary: 'Edit', status: 'completed', timestamp: 1, changedFiles: [],
});
const json = (value: unknown) => ({ ok: true, json: async () => value });
const checks = { report: { status: 'pass', checks: [{ kind: 'typecheck', status: 'skip' }, { kind: 'lint', status: 'pass' }] },
  evidence: { kind: 'engineering_verification', sessionId: 's', runId: 'r', verdict: 'verified', bundleId: 'b' } };

beforeEach(() => {
  useSessionStore.setState({ sessionId: 's' });
  vi.stubGlobal('fetch', vi.fn());
  store().restoreHistory('s', [row('same')], 2, true);
});
afterEach(() => { store().clearAll(); vi.unstubAllGlobals(); });

it('anchors older rows to the durable page even if the provider reuses a tool id on a new run', async () => {
  store().addActivity(row('same', 'r2'));
  vi.mocked(fetch).mockResolvedValueOnce(json({ activities: [row('old')], total: 3, hasMore: false }) as Response);
  await Promise.all([store().loadMoreActivities(), store().loadMoreActivities()]);
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(fetch).toHaveBeenCalledWith('/api/sessions/s/activities?before=same&limit=50', expect.anything());
  expect([...store().activities.keys()]).toEqual(['tool:r:same', 'tool:r2:same', 'tool:r:old']);
  expect(store().hasMoreHistory).toBe(false);
});

it('isolates late pages, review failures and project checks even after returning to the same session', async () => {
  const page = defer();
  const review = defer();
  const verification = defer();
  vi.mocked(fetch).mockReturnValueOnce(page.promise).mockReturnValueOnce(review.promise).mockReturnValueOnce(verification.promise);
  const requests = [store().loadMoreActivities(), store().submitDecision('tool:r:same', 'approved'), store().checkProject('tool:r:same')];
  store().restoreHistory('other', [], 0, false);
  store().restoreHistory('s', [row('same')], 1, false);
  page.resolve(json({ activities: [row('old')], total: 20, hasMore: true }) as Response);
  review.reject(new Error('old error'));
  verification.resolve(json(checks) as Response);
  await Promise.all(requests);
  expect(store().activities.size).toBe(1);
  expect(store().activities.get('tool:r:same')).toEqual(row('same'));
  expect(store().decisionRequests.size).toBe(0);
  expect(store().hasMoreHistory).toBe(false);
  expect(store().totalActivityCount).toBe(1);
});

it('rejects foreign rows without losing the page cursor and can retry', async () => {
  vi.mocked(fetch)
    .mockResolvedValueOnce(json({ activities: [{ ...row('old'), sessionId: 'other' }], total: 2, hasMore: false }) as Response)
    .mockResolvedValueOnce(json({ activities: [row('old')], total: 2, hasMore: false }) as Response);
  await store().loadMoreActivities();
  expect(store().historyError).toBeTruthy();
  expect(store().activities.size).toBe(1);
  await store().loadMoreActivities();
  expect(store().historyError).toBeUndefined();
  expect(store().activities.size).toBe(2);
});

it('checks only on demand, sends the actual Run and never treats skipped checks as a complete pass', async () => {
  expect(fetch).not.toHaveBeenCalled();
  vi.mocked(fetch).mockResolvedValueOnce(json(checks) as Response);
  await Promise.all([store().checkProject('tool:r:same'), store().checkProject('tool:r:same')]);
  expect(fetch).toHaveBeenCalledTimes(1);
  const [url, request] = vi.mocked(fetch).mock.calls[0];
  expect(url).toBe('/api/verify/run-checks');
  expect(request?.headers).toMatchObject({ 'X-Session-Id': 's' });
  expect(JSON.parse(String(request?.body))).toEqual({ runId: 'r', failFast: false, checks: [
    { kind: 'typecheck', timeout_ms: 60000 }, { kind: 'lint', timeout_ms: 60000 },
  ] });
  const item = store().activities.get('tool:r:same');
  expect(item?.projectCheck).toMatchObject({ bundleId: 'b', verificationStatus: 'has_warning' });
  expect(item?.decision).toBeUndefined();
});

it('refuses to attach a different Run’s project result', async () => {
  vi.mocked(fetch).mockResolvedValueOnce(json({ ...checks, evidence: { ...checks.evidence, runId: 'other' } }) as Response);
  await store().checkProject('tool:r:same');
  expect(store().activities.get('tool:r:same')?.projectCheck?.verificationStatus).toBe('failed');
});

it.each([
  ['stale', 'pass', 'pass', 'pass', 'has_warning', '证据已过期'],
  ['stale', 'fail', 'pass', 'fail', 'has_error', '证据已过期'],
  ['stale', 'skip', 'skip', 'skip', 'skipped', '证据已过期'],
  ['inconclusive', 'pass', 'pass', 'pass', 'has_warning', '结论不确定'],
  ['inconclusive', 'pass', 'skip', 'pass', 'has_warning', '结论不确定'],
])('keeps the evidence link for %s on a %s report (%s, %s)', async (verdict, status, typecheck, lint, verificationStatus, note) => {
  vi.mocked(fetch).mockResolvedValueOnce(json({
    report: { status, checks: [{ kind: 'typecheck', status: typecheck }, { kind: 'lint', status: lint }] },
    evidence: { ...checks.evidence, verdict },
  }) as Response);
  await store().checkProject('tool:r:same');
  const result = store().activities.get('tool:r:same')?.projectCheck;
  expect(result).toMatchObject({ bundleId: 'b', verificationStatus });
  expect(result?.summary).toContain(note);
  expect(result?.summary).toMatch(/类型检查.+，静态检查.+/);
});

it.each([
  ['inconclusive', 'fail', 'fail'],
  ['inconclusive', 'skip', 'skip'],
  ['stale', 'pass', 'fail'],
  ['verified', 'fail', 'fail'],
  ['unknown', 'pass', 'pass'],
])('rejects inconsistent receipts (%s, report %s, lint %s)', async (verdict, status, lint) => {
  vi.mocked(fetch).mockResolvedValueOnce(json({
    report: { status, checks: [{ kind: 'typecheck', status: 'skip' }, { kind: 'lint', status: lint }] },
    evidence: { ...checks.evidence, verdict },
  }) as Response);
  await store().checkProject('tool:r:same');
  expect(store().activities.get('tool:r:same')?.projectCheck).toEqual({
    summary: '检查结论与明细不一致', verificationStatus: 'failed',
  });
});

it.each([
  [403, 'VERIFY_ADMISSION_DENIED', '未获授权'],
  [409, 'VERIFY_OBSERVATION_INCOMPLETE', '缺少完整回执'],
  [400, 'VERIFY_BASH_UNAVAILABLE', '工具范围'],
] as const)('explains HTTP %i without replaying checks or showing raw errors', async (status, code, label) => {
  vi.mocked(fetch).mockResolvedValueOnce({ ...json({ code, message: 'sensitive' }), ok: false, status } as Response);
  await store().checkProject('tool:r:same');
  const result = store().activities.get('tool:r:same')?.projectCheck;
  expect(result?.summary).toContain(label);
  expect(result?.summary).not.toContain('sensitive');
  expect(result?.bundleId).toBeUndefined();
  expect(fetch).toHaveBeenCalledTimes(1);
});
