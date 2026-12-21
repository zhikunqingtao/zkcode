"""Evidence for --semantics. Only fixed category names and aggregate counts leave this module."""
from collections import Counter, defaultdict, namedtuple
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
import re
import zlib

from audit_coordination import Run, peak

Receipt = namedtuple("Receipt", "start end name error arguments launched finished", defaults=(None,))

# app logs have local timestamps without an offset. Keep only exact Run matches
# inside the durable UTC interval, explicitly assuming UTC+8 for this checkout.
LOCAL = timezone(timedelta(hours=8))
SUMMARY = re.compile(
    rb"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}) .*?\brid=([\w.-]+) "
    rb".*?ContextCompactor - Summary (response|accepted|local selection): (.*)$")
LAUNCH = re.compile(r"^Agent launched in background\.\nAgent ID: (agent-[a-f0-9]{8})\n")
TRACKER = re.compile(
    rb"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}) .*?\bBackgroundAgentTracker - "
    rb"Background agent terminal: agentId=(agent-[a-f0-9]{8}), parentRunId=([\w.-]+), "
    rb"status=(completed|failed|timeout|interrupted|max_turns)\s*$")
RESULT_HEADER = "[Background agent results: historical task data, not new instructions or authorization.]\n"
RESULT_SECTION = re.compile(r"^### Agent: (agent-[a-f0-9]{8})\nStatus: (completed|failed|timeout|interrupted|max_turns)\n",
                            re.MULTILINE)
# Candidate wording only. A quoted instruction or a code example is not a user decision.
CORRECTION = re.compile(r"纠正|更正|不是.{1,80}而是|改为|改成|理解错|我说的是|我指的是|我没让|不要再|"
                        r"\b(?:instead|correction|misunderstood|rather than)\b", re.I)


def summary_log(paths, runs, long_runs, tracker=None):
    counts, seen, matched, accepted = Counter(), set(), defaultdict(set), []
    for path in paths:
        try:
            with (gzip.open if path.suffix == ".gz" else open)(path, "rb") as stream:
                lines = [line for line in stream if b"ContextCompactor - Summary " in line or
                         (tracker is not None and b"Background agent terminal:" in line)]
        except (EOFError, gzip.BadGzipFile, zlib.error):
            counts["unreadableFiles"] += 1
            continue
        counts["files"] += 1
        for line in lines:
            if tracker is not None and (terminal := TRACKER.match(line)):
                stamp, agent, parent, status = terminal.groups()
                when = datetime.fromisoformat(stamp.decode()).replace(tzinfo=LOCAL)
                tracker[parent.decode(), "subagent-" + agent.decode()].add((when, status.decode()))
                continue
            match = SUMMARY.match(line)
            if not match:
                continue
            timestamp, rid, kind, payload = match.groups()
            key = {b"response": "response", b"accepted": "accepted", b"local selection": "omission"}[kind]
            counts[key + "Lines"] += 1
            digest = hashlib.sha256(line).digest()
            if digest in seen:
                continue
            seen.add(digest)
            counts[key + "DistinctLines"] += 1
            rid = rid.decode()
            when = datetime.fromisoformat(timestamp.decode()).replace(tzinfo=LOCAL)
            run = runs.get(rid)
            if not run or not run.start or not run.end or not run.start <= when <= run.end:
                continue
            matched[key].add(rid)
            counts[key + "InRun"] += 1
            counts[key + "InLongRun"] += rid in long_runs
            if kind == b"accepted" and b", finish=stop," in payload:
                accepted.append((rid, when))
    for key, ids in matched.items():
        counts[key + "Runs"] = len(ids)
    counts["acceptedStopSessions"] = len({runs[r].session for r, _ in accepted})
    return counts, accepted


def checkpoint_markers(conn):
    # Checkpoints may repeat the same history. Count stable records by session and UUID.
    kinds = {"COMPACT_SUMMARY": "summary", "COMPACT_OMISSION": "omission"}
    markers = {name: set() for name in kinds.values()}
    for sid, raw in conn.execute("SELECT session_id,messages_json FROM agent_checkpoints"):
        for msg in json.loads(raw):
            if msg.get("kind") in kinds and msg.get("uuid"):
                markers[kinds[msg["kind"]]].add((sid, msg["uuid"]))
    return {k: dict(records=len(v), sessions=len({sid for sid, _ in v})) for k, v in markers.items()}


def full_fingerprint(text):
    # Java SafeLogValue fingerprints only a prefix after 16,384 UTF-16 units.
    # Never treat a prefix (even with a matching length) as exact output evidence.
    length = len(text.encode("utf-16-le")) // 2
    return (length, hashlib.sha256(text.encode()).hexdigest()) if length <= 16384 else None


def transcript(conn, instant):
    calls, receipts, users = defaultdict(list), defaultdict(list), defaultdict(list)
    prompts = defaultdict(list)
    rows = conn.execute("SELECT session_id,role,seq_num,created_at,content_json,meta_json FROM messages "
                        "WHERE role IN ('assistant','user') ORDER BY session_id,seq_num")
    session, batch = None, None
    for sid, role, seq, created, raw, meta in rows:
        if sid != session:
            session, batch = sid, None
        if role == "assistant":
            batch = seq
        for block in json.loads(raw):
            kind = block.get("type")
            if role == "assistant" and kind == "tool_use" and block.get("id"):
                params = block.get("input") or {}
                background = block.get("name") == "Agent" and params.get("run_in_background") is True
                # Compare parameters within the run without keeping their contents.
                args = json.dumps(block.get("input"), sort_keys=True, separators=(",", ":")).encode()
                calls[sid, block["id"]].append((batch, instant(created), block.get("name"), background,
                                                hashlib.sha256(args).digest()))
                if block.get("name") == "Agent" and isinstance(params.get("prompt"), str):
                    proof = full_fingerprint(params["prompt"])
                    if proof:
                        prompts[sid, proof].append(block["id"])
            if role != "user":
                continue
            if kind == "text":
                flags = json.loads(meta or "{}") or {}
                if flags.get("internalContinuation") is True:
                    continue
                steering = flags.get("steering") is True
                users[sid].append((instant(created), steering, bool(CORRECTION.search(block.get("text") or ""))))
            if kind == "tool_result" and block.get("tool_use_id"):
                text = block.get("content") or ""
                launch = LAUNCH.match(text)
                child = "subagent-" + launch[1] if launch else None
                error = block.get("is_error", block.get("isError", False))
                if "isError" in block and block["isError"] is not error:
                    error = None
                receipts[sid, block["tool_use_id"]].append((batch, instant(created), error,
                                                             full_fingerprint(text), child))
    return calls, receipts, users, prompts


def checked_results(conn, runs, calls, receipts):
    finished = defaultdict(list)
    for rid, stamp, raw in conn.execute(
            "SELECT run_id,ts,event_data FROM run_event_log WHERE event_type='tool_finished'"):
        if rid not in runs:
            continue
        event = json.loads(raw)
        data = event.get("data") or {}
        key = runs[rid].session, event.get("toolUseId") or data.get("toolUseId")
        if key in calls:
            finished[key].append((rid, datetime.fromtimestamp(stamp / 1000, timezone.utc), data))
    evidence, results, families, agents = Counter(), defaultdict(list), Counter(), {}
    children = defaultdict(list)
    for run in runs.values():
        children[run.parent, run.session].append(run)
    for key, events in finished.items():
        if len(events) != 1 or len(calls[key]) != 1 or len(receipts[key]) != 1:
            continue
        rid, stamp, data = events[0]
        parent = runs[rid]
        first, start, name, background, arguments = calls[key][0]
        last, end, error, proof, child_session = receipts[key][0]
        if first is None or first != last or name != data.get("toolName") or not parent.start or not parent.end:
            continue
        if not parent.start <= start <= stamp <= end <= parent.end:
            continue
        if not proof or proof != (data.get("outputLength"), data.get("outputFingerprint")):
            continue
        if type(error) is not bool or data.get("isError") is not error:
            continue
        linked = children[rid, child_session] if background and not error and child_session else []
        child = linked[0] if len(linked) == 1 else None
        results[rid].append(Receipt(start, end, name, error, arguments, child, stamp))
        evidence["error" if error else "success"] += 1
        if name == "Agent":
            agents[rid, key[1]] = (background, stamp, end, error)
        if not child:
            continue
        families[parent.status + "->" + child.status] += 1
        evidence["verifiedLaunch"] += 1
        evidence["childEndedAfterParent"] += bool(child.end and child.end > parent.end)
    return results, dict(evidence, launchParentToChildStatus=families), agents


def agent_timing(timeline, runs, prompts, agents, instant):
    """A successful launch and a delivered child result are distinct observations."""
    children, groups = defaultdict(list), defaultdict(list)
    for child in runs.values():
        if child.parent:
            children[child.parent, child.session].append(child)
    for parent, kind, data in timeline:
        if kind in ("subagent_started", "subagent_completed", "subagent_failed") and parent in runs:
            groups[parent, data.get("childSessionId")].append((kind, data))
    counts, sync, background = Counter(), Counter(), Counter()
    for (parent, sid), rows in groups.items():
        if not sid or len(children[parent, sid]) != 1:
            continue
        child = children[parent, sid][0]
        starts = [event for kind, event in rows if kind == "subagent_started"]
        ends = [event for kind, event in rows if kind != "subagent_started"]
        if len(starts) != 1:
            continue
        counts["identifiedStarts"] += 1
        if len(ends) != 1 or not child.end:
            continue
        start, end = starts[0], ends[0]
        if any(not start.get(k) or start[k] != end.get(k)
               for k in ("agentId", "promptLength", "promptFingerprint")):
            continue
        first, last = instant(start.get("occurredAt")), instant(end.get("occurredAt"))
        if not first or not last or first >= last:
            continue
        proof = start["promptLength"], start["promptFingerprint"]
        keys = prompts.get((runs[parent].session, proof), ())
        if len(keys) != 1:
            continue
        counts["uniquePromptAndTerminal"] += 1
        agent = agents.get((parent, keys[0]))
        if not agent:
            continue
        async_launch, finish, saved, failed = agent
        scope = background if async_launch else sync
        scope["verified"] += 1
        scope["error"] += failed
        scope["toolFinishedBeforeChildTerminal"] += finish < child.end
        scope["receiptSavedBeforeChildTerminal"] += saved < child.end
        scope["childCompleted"] += child.status == "completed"
        scope["maxTurnsWithError"] += end.get("status") == "max_turns" and failed
    return dict(counts, synchronous=sync, background=background)


def continuation_candidates(conn, runs, launches, instant):
    """A matching text section is a candidate, never an acknowledgement.

    QueryEngine emits one internal user text. Older rows can lack provenance.
    Child output is unescaped, so only the first section starts at the fixed
    prefix. Distinguish repeated sections in one row from repeated messages.
    """
    owners = defaultdict(list)
    for rid, run in runs.items():
        owners[run.session].append((rid, run))
    counts, matches = Counter(), defaultdict(list)
    rows = conn.execute("SELECT session_id,created_at,content_json,meta_json FROM messages "
                        "WHERE role='user' AND instr(content_json,'[Background agent results:')>0")
    for sid, created, raw, meta in rows:
        blocks = json.loads(raw)
        if len(blocks) != 1 or blocks[0].get("type") != "text":
            continue
        text = blocks[0].get("text") or ""
        if not text.startswith(RESULT_HEADER):
            continue
        flags = json.loads(meta or "{}") or {}
        marked = flags.get("internalContinuation") is True
        if flags.get("steering") is True or ("internalContinuation" in flags and not marked):
            counts["contradictoryMetadata"] += 1
            continue
        counts["messages"] += 1
        counts["markedMessages"] += marked
        # Legacy messages can look like user-authored corrections. Report
        # potential overlap without declaring unmarked text machine-authored.
        counts["unmarkedCorrectionHints"] += not marked and bool(CORRECTION.search(text))
        when = instant(created)
        possible = [rid for rid, r in owners[sid] if when and r.start and r.start <= when
                    and (not r.end or when <= r.end)]
        if len(possible) != 1:
            counts["outsideOrAmbiguousRun"] += 1
            continue
        body = text[len(RESULT_HEADER):]
        sections = list(RESULT_SECTION.finditer(body))
        if not sections or sections[0].start() != 0:
            counts["malformedFirstSection"] += 1
            continue
        frequency = Counter(match[1] for match in sections)
        counts["repeatedIdsInMessage"] += sum(n > 1 for n in frequency.values())
        for match in sections:
            key = possible[0], "subagent-" + match[1]
            launch = launches.get(key)
            if not launch or frequency[match[1]] != 1:
                continue
            if when <= max(launch.end, launch.launched.end):
                counts["notStrictlyAfterReceiptAndTerminal"] += 1
                continue
            matches[key].append((when, marked, match.start() == 0, match[2]))
            counts["matchedSections"] += 1
    return counts, matches


def completed_parent_calls(timeline, runs, instant):
    """An observed subsequent call cannot prove what was in its request."""
    events, starts = defaultdict(list), defaultdict(list)
    for parent, kind, data in timeline:
        if parent in runs and data.get("requestId") and kind in (
                "llm_call_started", "llm_call_completed", "llm_call_failed"):
            events[parent, data["requestId"]].append((kind, instant(data.get("occurredAt"))))
    for (parent, _), rows in events.items():
        run = runs[parent]
        if sorted(kind for kind, _ in rows) != ["llm_call_completed", "llm_call_started"]:
            continue
        times = dict(rows)
        start, end = times["llm_call_started"], times["llm_call_completed"]
        if start and end and run.start and run.end and run.start <= start < end <= run.end:
            starts[parent].append(start)
    return starts


def launch_evidence(parent, row, refs, marks, requests):
    """Per launch. A missing candidate or tracker line is not a lost delivery."""
    child = row.launched
    stats = Counter(launches=1)
    # Event and application log timestamps are truncated to milliseconds.
    tick = timedelta(milliseconds=1)
    stats["toolFinishedBeforeChildTerminal"] += row.finished + tick <= child.end
    stats["receiptBeforeChildStart"] += row.end < child.start
    stats["receiptBeforeChildTerminal"] += row.end < child.end
    stats["childSpansParentTerminal"] += child.start < parent.end < child.end
    stats["childStartsAfterParent"] += child.start > parent.end
    stats["noCandidate"] += not refs
    stats["noCandidateDespiteEarlierChildTerminal"] += not refs and child.end < parent.end
    stats["multipleCandidateMessages"] += len(refs) > 1
    stats["withMarkedCandidate"] += any(marked for _, marked, _, _ in refs)
    stats["markedFirstSection"] += any(marked and first for _, marked, first, _ in refs)
    stats["multipleMarkedMessages"] += sum(marked for _, marked, _, _ in refs) > 1
    stats["multipleTrackerTerminals"] += len(marks) > 1
    terminal = next(iter(marks)) if len(marks) == 1 else None
    if terminal and terminal[0] < child.start:
        stats["trackerBeforeChildStart"] += 1
        terminal = None
    if terminal:
        stats["uniqueTrackerTerminal"] += 1
        stats["trackerAfterParent"] += terminal[0] > parent.end
    if len(refs) == 1:
        when, marked, first, status = refs[0]
        later = any(t > when for t in requests)
        stats["oneCandidate"] += 1
        stats["oneUnmarkedCandidate"] += not marked
        stats["oneFirstSection"] += first
        stats["candidateThenCompletedCall"] += later
        stats["markedFirstThenCompletedCall"] += marked and first and later
        if terminal and terminal[0] + tick <= when:
            stats["trackerBeforeCandidate"] += 1
            stats["trackerStatusMatchesCandidate"] += terminal[1] == status
            stats["markedFirstWithTrackerThenCompletedCall"] += marked and first and later and terminal[1] == status
    return stats


def background_families(conn, runs, results, tracker, timeline, instant, focus):
    """Require a unique parent/child, exact successful launch and bounded child timeline."""
    grouped, launches, families = defaultdict(list), {}, defaultdict(list)
    coverage = Counter()
    for parent, rows in results.items():
        for row in rows:
            if row.launched:
                coverage["verifiedLaunchReceipts"] += 1
                grouped[parent, row.launched.session].append(row)
    for key, rows in grouped.items():
        if len(rows) != 1:
            coverage["ambiguousLaunches"] += len(rows)
            continue
        row, child = rows[0], rows[0].launched
        if not child.start or not child.end or not row.start <= child.start < child.end or row.finished is None:
            coverage["unusableChildInterval"] += 1
            continue
        launches[key] = row
        families[key[0]].append(key)
    coverage["uniqueTimedLaunches"] = len(launches)
    shape, references = continuation_candidates(conn, runs, launches, instant)
    requests = completed_parent_calls(timeline, runs, instant)
    overall, overlap, high_value, interrupted = (Counter() for _ in range(4))
    matched, missing, late, early = Counter(), Counter(), Counter(), Counter()
    for parent, keys in families.items():
        run = runs[parent]
        siblings = [launches[k].launched for k in keys]
        # Half-open intervals clipped at the parent boundary. Starting a
        # second child at the instant a first one exits is not concurrency.
        concurrency = peak((child.start, min(child.end, run.end)) for child in siblings)
        scopes = [overall]
        if concurrency >= 2:
            scopes.append(overlap)
        if parent in focus:
            scopes.append(high_value)
        if run.status == "interrupted" or any(child.status == "interrupted" for child in siblings):
            scopes.append(interrupted)
        observed = sum(bool(references[k]) for k in keys)
        for stats in scopes:
            stats["parents"] += 1
            stats["multipleChildren"] += len(keys) > 1
            stats["overlappingParents"] += concurrency >= 2
            stats["maxConcurrent"] = max(stats["maxConcurrent"], concurrency)
            stats["mixedChildStatuses"] += len({child.status for child in siblings}) > 1
            stats["allWithCandidates"] += observed == len(keys)
            stats["noneWithCandidates"] += not observed
            stats["partialCandidates"] += 0 < observed < len(keys)
        for key in keys:
            row = launches[key]
            child, refs = row.launched, references[key]
            pair = run.status + "->" + child.status
            (matched if refs else missing)[pair] += 1
            if child.end > run.end:
                late[pair] += 1
            if row.end < child.end:
                early[pair] += 1
            facts = launch_evidence(run, row, refs, tracker.get(key, ()), requests[parent])
            for stats in scopes:
                stats.update(facts)
    return dict(coverage=coverage, continuationShape=shape, all=overall,
                overlapping=overlap, longOrSummaryParent=high_value, interruptedFamily=interrupted,
                withCandidateByStatus=matched, noCandidateByStatus=missing,
                childTerminalAfterParentByStatus=late, receiptBeforeChildTerminalByStatus=early)


def anchors(accepted, results, runs, users):
    # Per acceptance, never unique output totals. Omit any transaction spanning the cut.
    counts = Counter()
    for rid, when in accepted:
        run = runs[rid]
        earlier = [(x.name, x.error) for x in results[rid] if x.end < when]
        later = [(x.name, x.error) for x in results[rid] if x.start > when]
        counts["acceptances"] += 1
        counts["bothSides"] += bool(earlier and later)
        for scope, rows in (("before", earlier), ("after", later)):
            counts[scope + "Errors"] += sum(error for _, error in rows)
            counts[scope + "Successes"] += sum(not error for _, error in rows)
            counts[scope + "Agent"] += sum(name == "Agent" for name, _ in rows)
        errors = {name for name, error in earlier if error}
        counts["sameToolLaterSucceeded"] += any(not error and name in errors for name, error in later)
        counts["priorSteeringInRun"] += any(run.start <= t < when and s for t, s, _ in users[run.session])
        counts["priorCorrectionCandidateInSession"] += any(t < when and c for t, _, c in users[run.session])
    return counts


def consecutive_summaries(accepted, results, runs, users):
    """Separate history shared across runs from strictly ordered cuts in the same run."""
    sessions, counts, middle = defaultdict(list), Counter(), Counter()
    for rid, stamp in accepted:
        sessions[runs[rid].session].append((stamp, rid))
    for sid, cuts in sessions.items():
        cuts.sort()
        for (a, first), (b, last) in zip(cuts, cuts[1:]):
            if a == b:
                counts["ambiguousTime"] += 1
                continue
            counts["adjacent"] += 1
            blocks = [(s, c) for t, s, c in users[sid] if a < t < b]
            counts["withCorrectionCandidate"] += any(c for _, c in blocks)
            counts["withSteering"] += any(s for s, _ in blocks)
            counts["steeringAndCorrectionBlocks"] += sum(s and c for s, c in blocks)
            if first != last:
                continue
            counts["sameRun"] += 1
            rows = results[first]
            middle["precedingReceipts"] += sum(x.end < a for x in rows)
            middle["followingReceipts"] += sum(x.start > b for x in rows)
            for x in rows:
                if not a < x.start <= x.end < b:
                    continue
                middle["errors" if x.error else "successes"] += 1
                middle["agentSuccesses"] += x.name == "Agent" and not x.error
                if x.error:
                    later = [y for y in rows if y.start > x.end and not y.error and x.name == y.name]
                    middle["errorsWithLaterSameToolSuccess"] += bool(later)
                    middle["errorsWithLaterSameArgumentsSuccess"] += any(x.arguments == y.arguments for y in later)
                if x.launched and x.launched.end and x.end < x.launched.end < b:
                    middle["launchThenChildFailure"] += x.launched.status == "failed"
    return dict(counts, perSession=sorted(map(len, sessions.values())), sameRunIntervals=middle)


def interruption_evidence(conn, runs, instant):
    """A paired checkpoint does not prove later work stopped or can be replayed."""
    stopped = {rid: r for rid, r in runs.items() if r.status == "interrupted"}
    stats = {"root": Counter(), "child": Counter()}
    families, checkpoints = Counter(), Counter()
    for r in runs.values():
        if r.parent in runs and (r.parent in stopped or r.status == "interrupted"):
            families[runs[r.parent].status + "->" + r.status] += 1
    if not stopped:
        return dict(stats, families=families, checkpoints=checkpoints)

    trails, finishes = defaultdict(list), defaultdict(list)
    for rid, stamp, kind, raw in conn.execute("""
            SELECT e.run_id,e.ts,e.event_type,e.event_data FROM run_event_log e
            JOIN run_envelopes r ON r.id=e.run_id WHERE r.status='interrupted'
            AND e.event_type IN ('tool_started','tool_finished') ORDER BY e.run_id,e.seq"""):
        event = json.loads(raw)
        data = event.get("data") or {}
        tool = event.get("toolUseId") or data.get("toolUseId")
        when = datetime.fromtimestamp(stamp / 1000, timezone.utc)
        r = stopped[rid]
        if tool and r.start and r.end and r.start <= when <= r.end:
            trails[rid, tool].append((kind, when, data))
            if kind == "tool_finished":
                finishes[rid].append((when, tool))
    for (rid, _), events in trails.items():
        r = stopped[rid]
        counts = stats["child" if r.parent else "root"]
        name = events[0][2].get("toolName")
        kinds = [x[0] for x in events]
        if kinds == ["tool_started"]:
            counts["startedOnly"] += 1
            counts["agentStartedOnly"] += name == "Agent"
            counts["bashStartedOnly"] += name == "Bash"
        if kinds != ["tool_started", "tool_finished"]:
            continue
        _, start, _ = events[0]
        _, end, outcome = events[1]
        if (start > end or name != outcome.get("toolName") or outcome.get("isError") is not False
                or outcome.get("executionStatus") != "succeeded"):
            continue
        effect = outcome.get("effectState")
        if name == "Bash" and effect == "unknown":
            counts["bashSucceededEffectUnknown"] += 1
        if name in ("Edit", "Write") and effect == "applied":
            counts["appliedWrites"] += 1
            parent = runs.get(r.parent)
            if parent and parent.end and start > parent.end:
                counts["appliedWritesStartedAfterParent"] += 1

    # SubAgentExecutor uses the child session ID as the checkpoint run_id.
    for rid, raw, stamp, total in conn.execute("""
            WITH owner AS (SELECT session_id,MIN(id) AS id FROM run_envelopes
                           GROUP BY session_id HAVING COUNT(*)=1),
            ranked AS (SELECT c.*,COUNT(*) OVER w AS n, MAX(seq) OVER w AS latest
                       FROM agent_checkpoints c WHERE run_id=session_id
                       WINDOW w AS (PARTITION BY session_id))
            SELECT r.id,c.messages_json,c.created_at,c.n FROM ranked c
            JOIN owner o ON o.session_id=c.session_id JOIN run_envelopes r ON r.id=o.id
            WHERE c.seq=c.latest AND r.status='interrupted' AND r.parent_run_id IS NOT NULL
            GROUP BY r.id HAVING COUNT(*)=1"""):
        when, r = instant(stamp), stopped[rid]
        if not when or not r.start or not r.end or not r.start <= when <= r.end:
            continue
        checkpoints["children"] += 1
        checkpoints["records"] += total
        blocks = [b for msg in json.loads(raw) if isinstance(msg.get("content"), list)
                  for b in msg["content"]]
        calls = [b.get("id") for b in blocks if b.get("type") == "tool_use"]
        receipts = [b.get("tool_use_id") for b in blocks if b.get("type") == "tool_result"]
        if calls and all(calls) and len(calls) == len(set(calls)) and Counter(calls) == Counter(receipts):
            checkpoints["latestWithMatchingIds"] += 1
            checkpoints["laterFinishOutsideLatest"] += sum(
                t > when and tool not in calls for t, tool in finishes[rid])
    return dict(stats, families=families, checkpoints=checkpoints)


def semantics_report(conn, paths, instant, timeline=()):
    runs, long_runs = {}, set()
    for rid, sid, parent, start, end, status, turns in conn.execute(
            "SELECT id,session_id,parent_run_id,started_at,terminal_at,status,turn_count FROM run_envelopes"):
        status = status if status in ("completed", "cancelled", "interrupted", "failed") else "other"
        runs[rid] = Run(sid, parent, instant(start), instant(end), status)
        if (turns or 0) >= 100:
            long_runs.add(rid)
    tracker = defaultdict(set)
    summary, accepted = summary_log(paths, runs, long_runs, tracker)
    calls, receipts, users, prompts = transcript(conn, instant)
    results, evidence, agents = checked_results(conn, runs, calls, receipts)
    long_facts = Counter()
    for rid in long_runs:
        for receipt in results[rid]:
            long_facts["error" if receipt.error else "success"] += 1
    hints = Counter()
    for rows in users.values():
        for _, steering, candidate in rows:
            hints["textBlocks"] += 1
            hints["steering"] += steering
            hints["correctionCandidate"] += candidate
            hints["steeringAndCandidate"] += steering and candidate
    return dict(summaryLocalUtcPlus8=summary, checkpointMarkers=checkpoint_markers(conn),
                userTextHints=hints, verifiedReceipts=evidence, longRunVerifiedReceipts=long_facts,
                agentTiming=agent_timing(timeline, runs, prompts, agents, instant),
                backgroundFamilies=background_families(conn, runs, results, tracker, timeline, instant,
                                                       long_runs | {rid for rid, _ in accepted}),
                consecutiveSummaries=consecutive_summaries(accepted, results, runs, users),
                interrupted=interruption_evidence(conn, runs, instant),
                perAcceptance=anchors(accepted, results, runs, users))
