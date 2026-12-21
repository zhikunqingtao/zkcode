"""Aggregates for audit-session-shapes.py --coordination. No transcript or identifier output."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from typing import NamedTuple, Optional


class BatchOrder:
    """Consume the main audit's session/sequence-ordered message scan, one batch at a time."""

    def __init__(self):
        self.session = None
        self.counts = Counter(reordered=0)
        self.agents = Counter()
        self.calls = []
        self.declarations = Counter()
        self.complete = []
        self.names = []
        self.receipts = []
        self.agent_count = 0

    def observe(self, session, role, blocks):
        if session != self.session or role == "assistant":
            self.flush()
            self.session = session
        if role == "user":
            if self.calls:
                self.receipts.extend(b.get("tool_use_id") for b in blocks if b.get("type") == "tool_result")
            return
        calls = [b for b in blocks if b.get("type") == "tool_use"]
        self.declarations.update((session, b.get("id")) for b in calls)
        agents = [b for b in calls if b.get("name") == "Agent"]
        n = len(agents)
        if n:
            self.agents["declarations"] += n
            self.agents["backgroundTrue"] += sum(
                (b.get("input") or {}).get("run_in_background") is True for b in agents)
            self.agents["maxPerBatch"] = max(n, self.agents["maxPerBatch"])
            if n > 1:
                self.agents["multipleBatches"] += 1
                self.agents["inMultipleBatches"] += n
                self.agents["multipleWithOtherTools"] += n < len(calls)
        if len(calls) >= 2:
            self.calls = [b.get("id") for b in calls]
            self.names = [b.get("name") for b in calls]
            self.agent_count = n

    def flush(self):
        ids, results = self.calls, self.receipts
        if not ids:
            return
        counts = self.counts
        counts["batches"] += 1
        if not all(ids) or len(set(ids)) != len(ids):
            counts["ambiguousDeclarations"] += 1
        elif Counter(ids) == Counter(results):
            self.complete.append((self.session, ids, self.names))
            counts["completeUnique"] += 1
            counts["reordered"] += ids != results
            counts["completeWithAgent"] += self.agent_count > 0
            counts["completeWithMultipleAgents"] += self.agent_count > 1
        else:
            # A duplicate and a missing result can occur together.
            counts["missingBatches"] += bool(set(ids) - set(results))
            counts["missingResults"] += len(set(ids) - set(results))
            counts["duplicateBatches"] += len(results) != len(set(results))
            counts["unexpectedBatches"] += bool(set(results) - set(ids))
            counts["agentOnlyWithoutResults"] += self.agent_count == len(ids) and not results
        self.calls, self.receipts = [], []


class Run(NamedTuple):
    session: str
    parent: Optional[str]
    start: Optional[datetime]
    end: Optional[datetime]
    status: str


def peak(intervals):
    """Half-open wall-clock intervals. Touching endpoints do not count as overlap."""
    active = highest = 0
    for _, delta in sorted(item for a, b in intervals if a is not None and b is not None and a < b
                           for item in ((a, 1), (b, -1))):
        active += delta
        highest = max(highest, active)
    return highest


def family_summary(runs, children, long_ids):
    peaks, by_status, late, long_children = Counter(), defaultdict(Counter), Counter(), Counter()
    for parent, siblings in children.items():
        root = runs[parent]
        high = peak((child.start, child.end) for child in siblings)
        peaks[high] += 1
        counts = by_status[root.status]
        counts["parents"] += 1
        counts["multipleChildren"] += len(siblings) >= 2
        counts["overlap"] += high >= 2
        counts["mixedChildStatuses"] += len({child.status for child in siblings}) > 1
        later = [child for child in siblings if child.end and root.end and child.end > root.end]
        counts["parentsWithLaterChildTerminal"] += bool(later)
        counts["laterChildTerminals"] += len(later)
        counts["childStartsAfterTerminal"] += sum(
            bool(root.end and child.start and child.start > root.end) for child in siblings)
        late.update(root.status + "->" + child.status for child in later)
        if parent in long_ids:
            long_children["parents"] += 1
            long_children["maxOverlap"] = max(long_children["maxOverlap"], high)
            long_children["maxChildren"] = max(long_children["maxChildren"], len(siblings))
            long_children.update(child.status for child in siblings)
    return dict(parents=len(children), children=sum(map(len, children.values())),
                maxChildren=max(map(len, children.values()), default=0), peakDistribution=peaks,
                byParentStatus=by_status, laterChildByStatus=late, longParents=long_children)


class ToolPair(NamedTuple):
    run: str
    name: str
    start: int
    end: int
    start_seq: int
    end_seq: int


def compare_batches(order, pairs):
    """Compare event sequence within one Run to its complete, uniquely linked message batch."""
    groups = dict(all=Counter(), withAgent=Counter(), withMultipleAgents=Counter())
    for sid, ids, names in order.complete:
        if any(order.declarations[sid, tool] != 1 for tool in ids):
            continue
        linked = [pairs.get((sid, tool)) for tool in ids]
        if any(not pair or pair.name != name for pair, name in zip(linked, names)):
            continue
        if len({p.run for p in linked}) != 1:
            continue
        adjacent = list(zip(linked, linked[1:]))
        stats = dict(batches=1, overlapping=int(peak((p.start, p.end) for p in linked) > 1),
                     startSeqReordered=int(any(a.start_seq > b.start_seq for a, b in adjacent)),
                     finishSeqReordered=int(any(a.end_seq > b.end_seq for a, b in adjacent)),
                     finishMsReordered=int(any(a.end > b.end for a, b in adjacent)))
        groups["all"].update(stats)
        if "Agent" in names:
            groups["withAgent"].update(stats)
        if names.count("Agent") > 1:
            groups["withMultipleAgents"].update(stats)
    return groups


def tool_summary(conn, runs, long_ids, order):
    # Match the RunRecoveryProjectionService envelope fallback. Never pair across runs.
    events, after = defaultdict(list), defaultdict(Counter)
    late_runs, quality = defaultdict(set), Counter()
    for run, seq, kind, stamp, raw in conn.execute(
            "SELECT run_id,seq,event_type,ts,event_data FROM run_event_log "
            "WHERE event_type IN ('tool_started','tool_finished') ORDER BY run_id,seq"):
        if run not in runs:
            continue
        event = json.loads(raw)
        data = event.get("data") or {}
        tool = event.get("toolUseId") or data.get("toolUseId")
        name = data.get("toolName")
        parent = runs.get(runs[run].parent)
        if (kind == "tool_started" and parent and parent.end
                and datetime.fromtimestamp(stamp / 1000, timezone.utc) > parent.end):
            after[parent.status][name if name in ("Read", "Grep", "Glob", "Bash", "Edit", "Write") else "other"] += 1
            late_runs[parent.status].add(run)
        if tool:
            events[run, tool].append((kind, stamp, name, seq))
        else:
            quality["missingIdEvents"] += 1

    by_run = defaultdict(list)
    pairs = {}
    for (run, tool), trail in events.items():
        key = runs[run].session, tool
        unique = key not in pairs
        # A second Run with the same ID makes the message link ambiguous, even
        # if one trail is incomplete. Per-Run intervals are still usable.
        pairs[key] = None
        if [row[0] for row in trail] != ["tool_started", "tool_finished"]:
            quality["incompleteOrRepeatedKeys"] += 1
            continue
        (_, start, name, first), (_, end, finished_name, last) = trail
        if finished_name and name != finished_name:
            quality["nameConflicts"] += 1
            continue
        quality["uniquePairs"] += 1
        if unique:
            pairs[key] = ToolPair(run, name, start, end, first, last)
        if start >= end:
            quality["sameMillisecond" if start == end else "inverted"] += 1
            continue
        by_run[run].append((start, end, name))
    groups = {"all": (), "agent": ("Agent",), "searchRead": ("Read", "Grep", "Glob"),
              "bash": ("Bash",), "fileWrites": ("Edit", "Write")}
    peaks = {}
    for label, names in groups.items():
        high = [peak((a, b) for a, b, n in rows if not names or n in names) for rows in by_run.values()]
        peaks[label] = dict(runs=sum(n > 0 for n in high), overlapping=sum(n > 1 for n in high),
                            maxPeak=max(high, default=0))
    return dict(quality=quality, peaks=peaks, linkedBatches=compare_batches(order, pairs),
                longRunsWithIntervals=len(long_ids.intersection(by_run)),
                startsAfterParentTerminal=after, childrenWithLateStarts={k: len(v) for k, v in late_runs.items()})


def recovery_summary(timeline, runs, long_ids, instant):
    """Only adjacent, strictly timed LLM/context events within one run are linked."""
    rows = defaultdict(list)
    counts = Counter()
    for run, kind, data in timeline:
        if run not in runs or kind not in ("llm_call_started", "llm_call_failed", "llm_call_completed",
                                          "llm_recovery_attempted", "context_compacted"):
            continue
        stamp = instant(data.get("occurredAt"))
        if stamp:
            rows[run].append((stamp, kind, data))
    counts["longRunsObserved"] = len(long_ids.intersection(rows))
    compact_runs = set()
    for run, events in rows.items():
        events.sort(key=lambda item: item[0])
        for i, (stamp, kind, data) in enumerate(events):
            if run in long_ids:
                counts["long." + kind] += 1
            if kind == "context_compacted":
                compact_runs.add(run)
                counts["compactions"] += 1
                before, after = data.get("beforeTokens"), data.get("afterTokens")
                if type(before) is int and type(after) is int and min(before, after) >= 0:
                    counts["estimatedBefore"] += before
                    counts["estimatedAfter"] += after
                    counts["reduced"] += after < before
            if kind != "llm_recovery_attempted" or data.get("strategy") != "collapse_drain":
                continue
            request = data.get("requestId")
            if not request or i == 0:
                continue
            at, previous, failure = events[i-1]
            if (previous != "llm_call_failed" or failure.get("requestId") != request
                    or failure.get("statusCode") != 400 or at >= stamp):
                continue
            counts["http400ThenRecovery"] += 1
            tail = events[i+1:i+4]
            if not tail:
                counts["noLaterEvent"] += 1
            if [event[1] for event in tail] != ["context_compacted", "llm_call_started", "llm_call_completed"]:
                continue
            (a, _, compact), (b, _, start), (c, _, done) = tail
            next_request = start.get("requestId")
            if (stamp < a < b < c and compact.get("mode") == "context_collapse_drain"
                    and next_request and next_request != request and done.get("requestId") == next_request):
                counts["recoveryCompactNextRequestCompleted"] += 1
    counts["compactedRuns"] = len(compact_runs)
    return counts


def coordination_report(conn, order, timeline, instant):
    runs, children = {}, defaultdict(list)
    long_ids, long_sessions, long_stats = set(), set(), Counter()
    for rid, sid, parent, start, end, status, turns, calls in conn.execute(
            "SELECT id,session_id,parent_run_id,started_at,terminal_at,status,turn_count,tool_call_count "
            "FROM run_envelopes"):
        status = status if status in ("completed", "cancelled", "interrupted", "failed") else "other"
        runs[rid] = Run(sid, parent, instant(start), instant(end), status)
        if turns is not None and turns >= 100:
            long_ids.add(rid)
            long_sessions.add(sid)
            long_stats[status] += 1
            long_stats["roots"] += parent is None
            long_stats["turns"] += turns
            long_stats["maxTurns"] = max(long_stats["maxTurns"], turns)
            long_stats["toolCalls"] += calls or 0
            long_stats["maxToolCalls"] = max(long_stats["maxToolCalls"], calls or 0)
    for run in runs.values():
        if run.parent in runs:
            children[run.parent].append(run)
    order.flush()
    return dict(longRuns=dict(long_stats, runs=len(long_ids), sessions=len(long_sessions)),
                families=family_summary(runs, children, long_ids), batchOrder=order.counts,
                agentBatches=order.agents, toolEvents=tool_summary(conn, runs, long_ids, order),
                recovery=recovery_summary(timeline, runs, long_ids, instant))
