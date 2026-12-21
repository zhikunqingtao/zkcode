/** Deliberate projection of the Rust workbench response. Do not keep interaction
 * prompts, raw tool inputs or unrelated session data in a global store. */
interface Message { messageId: string; text: string }
export interface Criterion { id?: string; candidateEvidenceBundleId?: string; text: string; status: string; detail?: string; evidenceBundleId?: string }
interface FileEntry {
    filePath: string; relativePath: string; primary: boolean; verified: boolean;
    state: string; mismatchDetail?: string; fileSize?: number;
}
export interface Delivery {
    stale: boolean; files: FileEntry[];
    unavailable?: { relativePath: string; state: string }[];
}
interface Evidence { baseline?: string; version: number; steps: string[]; bundleId: string; origin: string; kind: string; verdict: string; claim?: string }
interface Source { sourceId: string; url: string; title?: string; truncated: boolean }
interface Finding { sourceId: string; excerpt: string }
interface Activity {
    id: string; runId: string; toolName: string; status: string; cleanupStatus: string;
    sideEffectClass?: string;
    durationMs: number | null; fileCount: number; timestamp: number | null; errorCode?: string;
}
interface Summary { conclusion?: string; completed: string[]; issues: string[]; nextSteps: string[] }
export interface TaskOutcome {
    id: string;
    exitReason?: string;
    recovery: {
        usageComplete: boolean;
        cleanupConfirmed: boolean;
        children: { id: string; status: string }[];
    } | null;
    status: string;
    exact: boolean;
    request: Message | null;
    result: Message | null;
    summary: Summary;
    failure: string | null;
    pending: number;
    tools: string[];
    history: { total: number; activities: Activity[] } | null;
    verification: { readOnly: boolean; business: Criterion[]; technical: Criterion[]; overall: string; evidence: Evidence[] };
    delivery: Delivery;
    previous: { id: string; result: Message | null; delivery: Delivery } | null;
    research: { truncated: boolean; sources: Source[]; findings: Finding[] };
}

type Row = Record<string, unknown>;

function object(value: unknown): Row {
    if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('无效的任务记录');
    return value as Row;
}

function text(value: unknown): string {
    if (typeof value !== 'string') throw new Error('无效的任务字段');
    return value;
}

function optionalText(value: unknown): string | undefined {
    return value == null ? undefined : text(value);
}

function list<T>(value: unknown, parse: (row: Row) => T): T[] {
    if (!Array.isArray(value)) throw new Error('缺少任务明细');
    return value.map(item => parse(object(item)));
}

function message(value: unknown): Message | null {
    if (value == null) return null;
    const row = object(value);
    return { messageId: text(row.messageId), text: text(row.text) };
}

function criterion(row: Row): Criterion {
    return { id: optionalText(row.id), candidateEvidenceBundleId: optionalText(row.candidateEvidenceBundleId),
        text: text(row.text), status: text(row.status), detail: optionalText(row.detail),
        evidenceBundleId: optionalText(row.evidenceBundleId) };
}

function delivery(value: unknown): Delivery {
    const row = object(value);
    return {
        stale: row.stale !== false,
        unavailable: list(row.unavailable ?? [], file => ({
            relativePath: text(file.relativePath), state: text(file.state),
        })),
        files: list(row.files, file => ({
            fileSize: typeof file.fileSize === 'number' && Number.isSafeInteger(file.fileSize)
                && file.fileSize >= 0 ? file.fileSize : undefined,
            filePath: text(file.filePath), relativePath: text(file.relativePath), state: text(file.state),
            primary: file.primary === true, verified: file.verified === true && file.state === 'integrity_verified',
            mismatchDetail: optionalText(file.mismatchDetail),
        })),
    };
}

function count(value: unknown) {
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) throw new Error('无效的活动数据');
    return value;
}

function history(data: Row): TaskOutcome['history'] {
    if (data.activityCount == null) return null;
    const total = count(data.activityCount);
    const activities = list(data.activities, row => ({
        id: text(row.id), runId: text(row.runId), toolName: text(row.toolName),
        status: text(row.status), cleanupStatus: text(row.cleanupStatus),
        sideEffectClass: optionalText(row.sideEffectClass),
        durationMs: row.durationMs == null ? null : count(row.durationMs),
        fileCount: count(row.fileCount), timestamp: row.timestamp == null ? null : count(row.timestamp),
        errorCode: typeof row.errorCode === 'string' && /^[A-Z0-9_]{1,64}$/.test(row.errorCode) ? row.errorCode : undefined,
    }));
    if (total < activities.length || new Set(activities.map(row => row.id)).size !== activities.length) {
        throw new Error('工具记录计数不符');
    }
    return { total, activities: activities.sort((a, b) => (b.timestamp ?? -1) - (a.timestamp ?? -1)).slice(0, 200) };
}

// Project only the facts needed to prepare a manual follow-up. Never move
// historical prompts, tool arguments or execution configuration into a draft.
function recoveryReview(data: Row, root: Row): TaskOutcome['recovery'] {
    if (data.rootTask == null || !Array.isArray(data.taskTree)) return null;
    const task = object(data.rootTask);
    if (task.id !== root.taskId || task.currentRunId !== root.id || task.parentTaskId != null
        || task.sessionId !== root.sessionId || !task.id) return null;
    const tree = data.taskTree.map(object);
    if (!tree.some(row => row.id === task.id)
        || tree.some(row => row.rootTaskId !== task.id)) return null;
    return {
        usageComplete: data.usage != null && object(data.usage).complete === true
            && root.usageComplete === true && tree.every(row => row.usageComplete === true),
        cleanupConfirmed: [root, ...tree].every(row =>
            row.cleanupStatus === 'confirmed' || row.cleanupStatus === 'notRequired'),
        children: tree.filter(row => row.id !== task.id)
            .map(row => ({ id: text(row.id), status: text(row.status) })),
    };
}

export function parseOutcome(value: unknown, sessionId: string): TaskOutcome | null {
    const data = object(value);
    if (data.correlationMode === 'EMPTY' && data.rootRun === null) return null;
    const root = object(data.rootRun);
    const exact = data.correlationMode === 'EXACT';
    if (root.sessionId !== sessionId || !root.id || root.parentRunId != null ||
        (!exact && data.correlationMode !== 'UNBOUND')) throw new Error('任务归属不符');
    const verification = object(data.verification);
    const research = object(data.research);
    const summary = object(data.structuredSummary);
    const strings = (items: unknown) => Array.isArray(items) ? items.map(text) : [];
    const previous = data.currentFailure && data.previousAvailableDelivery
        ? object(data.previousAvailableDelivery) : null;
    const request = exact ? message(data.request) : null;
    const result = exact ? message(data.result) : null;
    if (request?.messageId !== (data.requestMessageId ?? undefined)
        || result?.messageId !== (data.resultMessageId ?? undefined)) throw new Error('消息绑定不符');
    if (typeof data.pendingActionCount !== 'number' || !Number.isSafeInteger(data.pendingActionCount)
        || data.pendingActionCount < 0) throw new Error('待处理项无效');
    return {
        id: text(root.id), status: text(root.status), exact, request, result,
        exitReason: optionalText(root.exitReason),
        recovery: exact && request ? recoveryReview(data, root) : null,
        summary: { conclusion: optionalText(summary.conclusion), completed: strings(summary.completed),
            issues: strings(summary.issues), nextSteps: strings(summary.nextSteps) },
        failure: data.currentFailure ? optionalText(object(data.currentFailure).reason) || text(root.status) : null,
        pending: data.pendingActionCount,
        history: history(data),
        tools: list(data.activeTools, tool => text(tool.toolName)),
        verification: {
            readOnly: verification.readOnly === true,
            business: list(verification.businessCriteria, criterion),
            technical: list(verification.technicalChecks, criterion),
            overall: text(verification.overallStatus),
            evidence: list(verification.evidence, row => ({
                baseline: optionalText(row.baseline), version: count(row.version ?? 0), steps: strings(row.steps),
                bundleId: text(row.bundleId), origin: text(row.origin), kind: text(row.kind),
                verdict: text(row.verdict), claim: optionalText(row.claim),
            })),
        },
        delivery: delivery(data.delivery),
        previous: previous && previous.rootRunId !== root.id ? {
            id: text(previous.rootRunId), delivery: delivery(previous.delivery), result: message(previous.result),
        } : null,
        research: {
            truncated: research.truncated === true,
            sources: list(research.sources, row => ({
                sourceId: text(row.sourceId), title: optionalText(row.title), url: text(row.url),
                truncated: row.truncated === true,
            })),
            findings: list(research.findings, row => ({ sourceId: text(row.sourceId), excerpt: text(row.excerpt) })),
        },
    };
}

export async function loadOutcome(sessionId: string, signal: AbortSignal) {
    const response = await fetch(`/api/sessions/${encodeURIComponent(sessionId)}/workbench/current`, {
        headers: { 'X-Session-Id': sessionId }, signal, cache: 'no-store',
    });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    return parseOutcome(await response.json(), sessionId);
}
