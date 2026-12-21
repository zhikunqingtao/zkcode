"""Summarize a quiescent ZhikunCode checkout without printing session content.

Run with python3 -B scripts/migration/audit-session-shapes.py --source ../zhikuncode.
Add --transport to correlate physical attempts with logical requests and Run exits.
Add --snapshots to examine snapshots lacking a same-session assistant tool declaration.
Add --coordination for long runs, child lifetimes, batch receipts and context recovery.
Add --semantics for summary evidence, exact receipt comparisons and Agent launches.
Counts come from independent retention windows. A message batch is one assistant
message, not a Run. Error text below is matched literally, never printed or run.
"""
import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime
import gzip
import json
import os
from pathlib import Path
import re
import sqlite3
import zlib

TOOLS = ("Bash", "Read", "Grep", "Edit", "Agent", "WebBrowser", "AskUserQuestion")
REASONS = ("deadline_exceeded", "incomplete", "interaction_expired", "internal_error",
           "max_turns", "model_finished", "service_restart", "tool_termination_unconfirmed",
           "user_cancelled")
LOG_EVENTS = ("llm_call_started", "llm_call_completed", "llm_call_failed",
              "llm_recovery_attempted", "context_compacted")
# StreamingToolExecutor.cancelled results, also handled by ToolCallTracker.
NOT_STARTED = ("Tool execution discarded", "Cancelled before execution",
               "Task cancelled before tool execution")


def inventory(source, transport=False):
    db = source / "backend/.ai-code-assistant/data.db"
    if any(os.path.lexists(str(db) + suffix) for suffix in ("-wal", "-shm", "-journal")):
        raise SystemExit("SQLite sidecar detected. Use a clean, closed source offline.")
    prefixes = ("observability-events", "app") if transport else ("observability-events",)
    logs = sorted(p for prefix in prefixes for p in (source / "log").glob(prefix + "*.log*")
                  if p.name.endswith((".log", ".log.gz")))
    files = {}
    for path in [db, *logs]:
        if path.is_symlink() or not path.is_file():
            raise SystemExit("Expected regular source files.")
        st = path.stat()
        files[path] = st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns
    return db, logs, files


def tool_events(conn):
    counts = Counter()
    tools = {name: Counter() for name in TOOLS}
    rows = conn.execute("SELECT event_data FROM run_event_log WHERE event_type='tool_finished'")
    for raw, in rows:
        data = json.loads(raw)["data"]
        name = data.get("toolName")
        counts["total"] += 1
        counts["missingName"] += not name
        counts["missingIsError"] += data.get("isError") is None
        if name not in tools:
            continue
        t = tools[name]
        t["finished"] += 1
        t["isError"] += data.get("isError") is True
        t["nonSuccessStatus"] += data.get("executionStatus") in ("failed", "timed_out", "cancelled")
        t["outputTruncated"] += data.get("outputTruncated") is True
        t["payloadTruncated"] += data.get("truncated") is True
        if name == "Edit" and data.get("failureCode") in (
                "FILE_READ_REQUIRED", "FILE_READ_STATE_STALE", "FILE_EDIT_MATCH_NOT_FOUND"):
            t[data["failureCode"]] += 1
    return dict(counts, tools=tools)


def count_bash_followups(counts, pending, outcomes):
    if not pending:
        return
    if pending.keys() != outcomes.keys() or "ambiguous" in outcomes.values():
        counts["multipleBashUnresolved"] += 1
        return
    counts["multipleBashComplete"] += 1
    prior_error = False
    skipped = 0
    for key, name in pending.items():
        if name == "Bash":
            skipped += prior_error and outcomes[key] == "notStarted"
            prior_error |= outcomes[key] == "error"
    counts["batchesWithLaterUnstartedBash"] += skipped > 0
    counts["laterUnstartedBash"] += skipped


def snapshot_shapes(conn, owners):
    """Count only unambiguous same-session tool IDs. Never emit IDs or file names."""
    grouped, paths, sizes, matched = Counter(), Counter(), Counter(), Counter()
    total = ambiguous = 0
    for sid, mid, path, size in conn.execute(
            "SELECT session_id, message_id, file_path, length(CAST(content AS BLOB)) "
            "FROM file_snapshots"):
        total += 1
        sizes[sid] += size or 0
        candidates = owners.get((sid, mid), ())
        if len(candidates) != 1:
            ambiguous += len(candidates) > 1
            continue
        batch, name = candidates[0]
        matched[name if name in ("Edit", "Write") else "other"] += 1
        grouped[batch] += 1
        paths[batch, path] += 1
    return dict(total=total, sessions=len(sizes), maxSessionBytes=max(sizes.values(), default=0),
                matched=matched, ambiguous=ambiguous, unmatched=total - sum(matched.values()) - ambiguous,
                batches=len(grouped), multipleSnapshots=sum(n > 1 for n in grouped.values()),
                repeatedPaths=sum(n > 1 for n in paths.values()))


def snapshot_evidence(conn, owners):
    """Separate child Run ownership from proof of a particular file edit."""
    counts, proof = Counter(), Counter()
    sessions, parents, parent_sessions = set(), set(), set()
    candidates = defaultdict(list)
    rows = conn.execute("""
        WITH single_run AS (
            SELECT session_id, MIN(id) AS id FROM run_envelopes GROUP BY session_id HAVING COUNT(*) = 1
        )
        SELECT f.session_id, f.message_id, f.operation, f.file_path, r.id, p.id, p.session_id,
               NOT EXISTS (SELECT 1 FROM messages m WHERE m.session_id = f.session_id),
               json_extract(s.metadata_json, '$.type') = 'subagent'
                   AND json_extract(s.metadata_json, '$.parent_session_id') = p.session_id
                   AND p.parent_run_id IS NULL
                   AND julianday(f.created_at) BETWEEN julianday(r.started_at) AND julianday(r.terminal_at)
        FROM file_snapshots f LEFT JOIN sessions s ON s.id = f.session_id
        LEFT JOIN single_run a ON a.session_id = f.session_id
        LEFT JOIN run_envelopes r ON r.id = a.id
        LEFT JOIN run_envelopes p ON p.id = r.parent_run_id""")
    for sid, tool, op, path, run, parent, parent_session, empty, linked in rows:
        if owners.get((sid, tool)):
            continue
        counts["unmatched"] += 1
        if not parent or not linked:
            counts["unresolvedRun"] += 1
            continue
        counts["singleChildRun"] += 1
        counts["withoutSessionMessages"] += empty
        counts[op if op in ("edit", "write") else "other"] += 1
        sessions.add(sid)
        parents.add(parent)
        parent_sessions.add(parent_session)
        candidates[run, tool].append((sid, path, op))

    events, artifacts = defaultdict(list), defaultdict(list)
    for run, kind, raw in conn.execute(
            "SELECT run_id, event_type, event_data FROM run_event_log "
            "WHERE event_type IN ('tool_started','tool_finished') ORDER BY run_id,seq"):
        event = json.loads(raw)
        key = run, event.get("toolUseId")
        if key in candidates:
            events[key].append((kind, event.get("data") or {}))
    for run, sid, tool, path, op in conn.execute(
            "SELECT m.run_id,m.session_id,e.tool_use_id,e.canonical_path,e.operation "
            "FROM artifact_manifests m JOIN artifact_entries e ON e.manifest_id=m.manifest_id"):
        if (run, tool) in candidates:
            artifacts[run, tool].append((sid, path, op))

    for key, snapshots in candidates.items():
        trail, entries = events[key], artifacts[key]
        if (not key[1] or len(snapshots) != 1 or len(entries) > 1
                or (trail and [kind for kind, _ in trail] != ["tool_started", "tool_finished"])):
            proof["ambiguousOrIncomplete"] += len(snapshots)
            continue
        sid, path, op = snapshots[0]
        name = {"edit": "Edit", "write": "Write"}.get(op)
        if entries and entries != [(sid, path, "modified")]:
            proof["conflicting"] += 1
            continue
        if trail:
            finished = trail[-1][1]
            if (not name or any(data.get("toolName") != name for _, data in trail)
                    or finished.get("isError") is not False or finished.get("executionStatus") != "succeeded"
                    or finished.get("effectState") != "applied" or finished.get("filePath") != path):
                proof["conflicting"] += 1
                continue
            counts["confirmed" + name] += 1
            proof["eventsAndManifest" if entries else "eventsOnly"] += 1
        else:
            proof["manifestOnly" if entries else "runOnly"] += 1
    return dict(counts, childSessions=len(sessions), parentRuns=len(parents),
                parentSessions=len(parent_sessions), toolEvidence=proof)


def batches(conn, roots, snapshots=False, order=None):
    """Pair only within the same session up to the next assistant message.

    Count later Bash calls with exact Java cancellation markers. Sequencing in
    the assistant request alone does not establish the cause of cancellation.
    """
    counts = Counter()
    pending, outcomes = {}, {}
    session = None
    sessions = defaultdict(Counter)
    owners = defaultdict(list)
    repeated, seen = set(), set()
    rows = conn.execute("SELECT session_id, role, content_json FROM messages "
                        "WHERE role IN ('assistant','user') ORDER BY session_id, seq_num")
    for batch, (sid, role, raw) in enumerate(rows):
        blocks = json.loads(raw)
        if order is not None:
            order.observe(sid, role, blocks)
        if sid != session:
            seen.clear()
        if role == "assistant" or sid != session:
            count_bash_followups(counts, pending, outcomes)
            pending, outcomes, session = {}, {}, sid
        if role == "assistant":
            calls = [b for b in blocks if b.get("type") == "tool_use"]
            counts["toolUses"] += len(calls)
            for call in calls:
                name = call.get("name")
                if call.get("id"):
                    owners[sid, call["id"]].append((batch, name))
                if name == "Grep":
                    params = call.get("input") or {}
                    counts["grepCalls"] += 1
                    counts["grepWithPath"] += bool(params.get("path"))
                    counts["grepWithNegation"] += any(
                        str(params.get(k, "")).startswith("!") for k in ("glob", "include"))
                counts["todoWrites"] += name == "TodoWrite"
                sessions[sid]["total"] += 1
                if call.get("name") in TOOLS:
                    sessions[sid][call["name"]] += 1
            ids = {b["id"] for b in calls if b.get("id")}
            if seen.intersection(ids):
                repeated.add(sid)
            seen.update(ids)
            if len(calls) < 2:
                continue
            names = [b.get("name") for b in calls]
            counts["multi"] += 1
            counts["multipleSearchReads"] += sum(n in ("Read", "Grep", "Glob") for n in names) >= 2
            for name in ("Bash", "Edit", "Agent"):
                counts["contains" + name] += name in names
                counts["only" + name] += all(n == name for n in names)
            if names.count("Bash") < 2:
                continue
            counts["multipleBash"] += 1
            ids = [b.get("id") for b in calls]
            if not all(ids) or len(set(ids)) != len(ids):
                counts["multipleBashUnresolved"] += 1
                continue
            pending = dict(zip(ids, names))
        elif pending:
            for block in blocks:
                key = block.get("tool_use_id")
                if block.get("type") != "tool_result" or key not in pending:
                    continue
                if key in outcomes:
                    outcomes[key] = "ambiguous"
                elif not block.get("is_error"):
                    outcomes[key] = "ok"
                elif block.get("content") in NOT_STARTED:
                    outcomes[key] = "notStarted"
                else:
                    outcomes[key] = "error"
    count_bash_followups(counts, pending, outcomes)
    # Rank by tool declarations only. No user text, session keys or provider IDs.
    top = sorted((v for k, v in sessions.items() if k in roots),
                 key=lambda v: v["total"], reverse=True)[:3]
    result = dict(counts, sessionsWithCalls=len(sessions), snapshots=snapshot_shapes(conn, owners),
                  sessionsReusingIdsAcrossBatches=len(repeated), topRootSessions=top)
    if snapshots:
        result["snapshotEvidence"] = snapshot_evidence(conn, owners)
    return result


def observations(logs, runs, timeline=None):
    totals, matched, overlap = Counter(unparsed=0), Counter(), set()
    # Correlate by upstream request within one Run, even across rotated files.
    # Never include identifiers, provider messages or raw error names in output.
    failures, recoveries = Counter(), Counter()
    rejected, drains = Counter(), Counter()
    for path in logs:
        with (gzip.open if path.suffix == ".gz" else open)(path, "rb") as stream:
            for line in stream:
                try:
                    event = json.loads(line[line.index(b"{"):])
                except ValueError:
                    totals["unparsed"] += 1
                    continue
                kind = event.get("eventType")
                data = event.get("data") or {}
                run = event.get("runId") or data.get("runId")
                if kind in LOG_EVENTS:
                    totals[kind] += 1
                if timeline is not None and (kind in LOG_EVENTS or kind in (
                        "run_termination_summary", "process_cancellation_summary",
                        "subagent_started", "subagent_completed", "subagent_failed")):
                    timeline.append((run, kind, data))
                if run not in runs:
                    continue
                overlap.add(run)
                scope, reason = runs[run]
                if kind in LOG_EVENTS:
                    matched[kind] += 1
                request = data.get("requestId")
                if kind == "llm_call_failed":
                    if (scope, reason) == ("root", "internal_error"):
                        error = data.get("errorType")
                        if data.get("statusCode") == 402:
                            error = "http402"
                        elif error not in ("transport_error", "response_interrupted", "error"):
                            error = "other"
                        failures[error] += 1
                    if request and data.get("statusCode") == 400:
                        rejected[run, request] += 1
                elif kind == "llm_recovery_attempted" and request and data.get("strategy") == "collapse_drain":
                    drains[run, request] += 1
    for (run, _), count in (drains & rejected).items():
        recoveries[runs[run][1]] += count
    return dict(files=len(logs), matchedRunIds=len(overlap), events=totals, eventsInRuns=matched,
                matchedRunsByExit=Counter(f"{runs[r][0]}.{runs[r][1]}" for r in overlap),
                rootInternalErrorCallFailures=failures, http400CollapseByRunExit=recoveries)


# Log4j application timestamps are local and only order attempts relative to one
# another. Compare occurredAt and SQLite terminal_at separately, both in UTC.
FINISHED = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}) .*?\brid=([\w.-]+) "
                      r".*?StreamTransportAttempt - LLM transport attempt finished: (.*)$")


def stage(fields):
    """Use only fixed categories. A finished local write says nothing about upstream execution."""
    phase, outcome = fields.get("phase"), fields.get("outcome")
    if phase == "before_send" and outcome == "failed":
        return "beforeSend"
    if phase == "request_started":
        if outcome == "cancelled":
            return "cancelledDuringRequest"
        if outcome == "response_interrupted":
            return {"failed": "interruptedDuringWrite", "completed": "interruptedAfterWrite"}.get(
                fields.get("requestBodyState"), "interruptedDuringRequest")
    if phase == "response":
        if outcome == "completed":
            return "completed"
        if outcome == "cancelled":
            return "cancelledDuringResponse"
        if outcome == "response_interrupted":
            return "interruptedDuringResponse"
        if outcome == "failed":
            status = fields.get("status")
            if status in ("400", "402", "403", "429", "500"):
                return "http" + status
            if status == "200":
                if int(fields.get("events", 0)) > 0:
                    return "http200FailureWithEvents"
                if int(fields.get("receivedBytes", 0)) > 0:
                    return "http200FailureBytesOnly"
            return "otherResponseFailure"
    return "other"


def finished_attempts(path):
    with (gzip.open if path.suffix == ".gz" else open)(path, "rb") as stream:
        for line in stream:
            if b"LLM transport attempt finished" not in line:
                continue
            match = FINISHED.match(line.decode(errors="replace"))
            if match:
                stamp, run, payload = match.groups()
                fields = dict(re.findall(r"(\w+)=([^,\s]+)", payload))
                if fields.get("attemptId") and fields.get("callId"):
                    yield fields["attemptId"], (run, fields["callId"]), (stamp, stage(fields))


def attempt_summary(calls):
    """The unit of retry is (Run, request), never a change of request after recovery."""
    retries, stages = Counter(), Counter()
    for rows in calls.values():
        stages.update(label for _, label in rows)
        if len(rows) > 1:
            ordered = sorted(rows)
            route = (ordered[0][1] + "->" + ordered[-1][1]
                     if len({stamp for stamp, _ in rows}) == len(rows) else "ambiguousOrder")
            retries[route] += 1
    return dict(runs=len({run for run, _ in calls}), requests=len(calls), attempts=sum(stages.values()),
                maxAttemptsPerRequest=max(map(len, calls.values()), default=0),
                attemptStages=stages, repeatedRequests=sum(retries.values()), retryFirstToLast=retries)


def cache_usage(timeline):
    # QueryEngine records zeroes even when callUsage is absent. Only claim the
    # numeric observations, not that a logged zero is a confirmed provider miss.
    counts = Counter(missingOrInvalid=0)
    for _, kind, data in timeline:
        if kind != "llm_call_completed":
            continue
        counts["completed"] += 1
        values = [data.get(k) for k in ("inputTokens", "outputTokens", "cacheReadInputTokens",
                                        "cacheCreationInputTokens")]
        if not all(type(v) is int and v >= 0 for v in values):
            counts["missingOrInvalid"] += 1
            continue
        inputs, outputs, reads, writes = values
        counts.update(inputTokens=inputs, outputTokens=outputs, readTokens=reads, writeTokens=writes,
                      withReads=int(reads > 0), withWrites=int(writes > 0),
                      withNeither=int(reads == writes == 0), zeroInput=int(inputs == 0),
                      withBoth=int(reads > 0 and writes > 0), cacheExceedsInput=int(reads + writes > inputs))
    return counts


def instant(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def transport_report(paths, runs, times, timeline):
    calls, seen = defaultdict(list), set()
    unreadable = duplicates = 0
    for path in paths:
        try:
            # Do not let a corrupt archive contribute a prefix or shadow its intact sibling.
            rows = list(finished_attempts(path))
        except (EOFError, gzip.BadGzipFile, zlib.error):
            unreadable += 1
            continue
        for attempt, key, row in rows:
            if attempt in seen:
                duplicates += 1
                continue
            seen.add(attempt)
            if key[0] in runs:
                calls[key].append(row)

    roots = defaultdict(list)
    for (run, _), rows in calls.items():
        if runs[run] == ("root", "internal_error"):
            roots[run].extend(rows)
    last_stages = Counter()
    for rows in roots.values():
        last = max(stamp for stamp, _ in rows)
        labels = {label for stamp, label in rows if stamp == last}
        last_stages[next(iter(labels)) if len(labels) == 1 else "ambiguousOrder"] += 1
    children = {r for r, _ in calls if runs[r] == ("child", "deadline_exceeded")}
    starts, terminal, failures, reported = {}, {}, {}, {}
    deadline = Counter()
    for run, kind, data in timeline:
        key = run, data.get("requestId")
        if kind == "llm_call_started" and key in calls:
            starts[key] = instant(data.get("occurredAt"))
        if kind in ("llm_call_failed", "llm_call_completed") and key in calls:
            reported[key] = data.get("attemptCount")
            if kind == "llm_call_failed":
                failures[key] = instant(data.get("occurredAt"))
        if kind == "run_termination_summary":
            terminal[run] = instant(data.get("occurredAt"))
            if run in children:
                deadline["quiescentSummaries"] += data.get("quiescent") is True
        if run in children and kind == "process_cancellation_summary":
            deadline["processCancellationSummaries"] += 1
            deadline["withActiveProcesses"] += (data.get("activeCount") or 0) > 0
            deadline["withUnconfirmedProcesses"] += (data.get("unconfirmedCount") or 0) > 0

    root_timing = Counter()
    cancelled = set()
    for (run, request), at in failures.items():
        if not at:
            continue
        start = starts.get((run, request))
        end = instant(times[run][1])
        if run in roots:
            root_timing["atOrAfterStart"] += bool(start and at >= start)
            root_timing["atOrBeforeTerminal"] += bool(end and at <= end)
            root_timing["atOrBeforeSummary"] += bool(terminal.get(run) and at <= terminal[run])
        if run in children and any(label.startswith("cancelled") for _, label in calls[run, request]):
            cancelled.add(run)
            deadline["cancelledRequests"] += 1
            deadline["failureAtOrAfterStart"] += bool(start and at >= start)
            deadline["failureAtOrBeforeTerminal"] += bool(end and at <= end)
            if terminal.get(run):
                delay = (terminal[run] - at).total_seconds()
                deadline["summaryWithinSecondAfterFailure"] += 0 <= delay <= 1
    deadline["runsWithCancelledRequest"] = len(cancelled)
    for run in children:
        start, end = map(instant, times[run])
        deadline["terminalAround30Minutes"] += bool(start and end and abs((end - start).total_seconds() - 1800) <= 1)

    return dict(completeFiles=len(paths) - unreadable, unreadableFiles=unreadable,
                distinctAttempts=len(seen), duplicateAttempts=duplicates,
                matched=attempt_summary(calls),
                matchedByExit=Counter(".".join(runs[r]) for r in {r for r, _ in calls}),
                reported=attempt_summary({k: calls[k] for k in reported}),
                attemptCountMismatch=sum(len(calls[k]) != n for k, n in reported.items()),
                reportedFailures=attempt_summary({k: calls[k] for k in failures}),
                internalErrorRoots=attempt_summary({k: v for k, v in calls.items() if k[0] in roots}),
                internalErrorLastAttemptByRun=last_stages,
                internalErrorFailures=attempt_summary({k: calls[k] for k in failures if k[0] in roots}),
                internalErrorFailureTiming=root_timing,
                deadlineChildren=attempt_summary({k: v for k, v in calls.items() if k[0] in children}),
                deadlineTiming=deadline, completedUsage=cache_usage(timeline))


def audit(source, transport=False, snapshots=False, coordination=False, semantics=False):
    db, logs, before = inventory(source, transport or semantics)
    order = None
    if coordination:
        from audit_coordination import BatchOrder, coordination_report
        order = BatchOrder()
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro&immutable=1", uri=True)) as conn:
        conn.executescript("PRAGMA query_only=ON; PRAGMA temp_store=MEMORY; PRAGMA trusted_schema=OFF;")
        result = {name: conn.execute("SELECT COUNT(*) FROM " + name).fetchone()[0]
                  for name in ("sessions", "messages", "run_envelopes")}
        runs = {scope: {"total": 0, "status": Counter(), "exitReason": Counter()}
                for scope in ("root", "child")}
        run_exits = {}
        statuses = ("completed", "cancelled", "interrupted", "failed")
        for rid, parent, status, reason in conn.execute(
                "SELECT id, parent_run_id, status, exit_reason FROM run_envelopes"):
            scope = "root" if parent is None else "child"
            reason = reason if reason in REASONS else "other"
            run_exits[rid] = scope, reason
            group = runs[scope]
            group["total"] += 1
            group["status"][status if status in statuses else "other"] += 1
            group["exitReason"][reason] += 1
        roots = {row[0] for row in conn.execute(
            "SELECT DISTINCT session_id FROM run_envelopes WHERE parent_run_id IS NULL")}
        longest, turns, calls = conn.execute(
            "SELECT MAX(turn_count), SUM(turn_count > 100), SUM(tool_call_count > 100) "
            "FROM run_envelopes WHERE parent_run_id IS NULL").fetchone()
        runs["root"].update(sessions=len(roots), maxTurns=longest, over100Turns=turns,
                            over100Calls=calls)
        # Provider labels are historical model names, not effective routing evidence.
        runs["root"]["byModelSubstring"] = {}
        for name in ("deepseek", "openrouter"):
            total, used, heavy, tool_calls = conn.execute(
                "SELECT COUNT(*), COUNT(*) FILTER(WHERE tool_call_count>0), "
                "COUNT(*) FILTER(WHERE tool_call_count>100), COALESCE(SUM(tool_call_count),0) "
                "FROM run_envelopes WHERE parent_run_id IS NULL AND instr(lower(model),?)>0",
                (name,)).fetchone()
            runs["root"]["byModelSubstring"][name] = dict(
                total=total, withTools=used, over100Calls=heavy, toolCalls=tool_calls)
        finished = tool_events(conn)
        finished["runs"] = conn.execute(
            "SELECT COUNT(DISTINCT run_id) FROM run_event_log "
            "WHERE event_type='tool_finished'").fetchone()[0]
        result.update(runs=runs, toolFinished=finished, batches=batches(conn, roots, snapshots, order))
        if transport:
            times = {rid: (start, end) for rid, start, end in conn.execute(
                "SELECT id, started_at, terminal_at FROM run_envelopes")}
        timeline = [] if transport or coordination or semantics else None
        result["observability"] = observations(
            [p for p in logs if p.name.startswith("observability-events")], run_exits, timeline)
        if coordination:
            result["coordination"] = coordination_report(conn, order, timeline, instant)
        if semantics:
            from audit_semantics import semantics_report
            result["semantics"] = semantics_report(
                conn, [p for p in logs if p.name.startswith("app")], instant, timeline)
    if transport:
        result["transport"] = transport_report(
            [p for p in logs if p.name.startswith("app")], run_exits, times, timeline)
    if before != inventory(source, transport or semantics)[2]:
        raise SystemExit("Input changed during analysis. No report produced.")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--transport", action="store_true",
                        help="Read complete application logs for transport, deadline and cache evidence")
    parser.add_argument("--snapshots", action="store_true",
                        help="Check unmatched snapshots against child runs, durable tool events and manifests")
    parser.add_argument("--coordination", action="store_true",
                        help="Summarize long runs, attached children, tool overlap and ordered batch results")
    parser.add_argument("--semantics", action="store_true",
                        help="Compare tool receipts and child outcomes around accepted summaries (app UTC+8)")
    args = parser.parse_args()
    try:
        print(json.dumps(audit(args.source.resolve(), args.transport, args.snapshots, args.coordination, args.semantics),
                         indent=2, sort_keys=True))
    except (OSError, EOFError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error):
        raise SystemExit("Could not read the expected source data. No report produced.") from None
