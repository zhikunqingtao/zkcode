"""Synthetic log and transaction fixtures, no application files required."""
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from audit_coordination import Run
from audit_semantics import (RESULT_HEADER, Receipt, agent_timing, background_families,
                             consecutive_summaries, full_fingerprint, interruption_evidence,
                             semantics_report, summary_log)


class SemanticAuditTests(unittest.TestCase):
    def test_launch_is_not_a_delivered_result_and_unrelated_receipts_do_not_count(self):
        with closing(sqlite3.connect(":memory:")) as db, tempfile.TemporaryDirectory() as scratch:
            db.executescript("""
                CREATE TABLE run_envelopes(id,session_id,parent_run_id,started_at,terminal_at,status,turn_count);
                INSERT INTO run_envelopes VALUES
                    ('r','private',NULL,'1970-01-01T00:00:00+00:00','1970-01-01T00:00:10+00:00','cancelled',100),
                    ('x','subagent-agent-aabbccdd','r','1970-01-01T00:00:01+00:00','1970-01-01T00:00:11+00:00','private',1);
                CREATE TABLE messages(session_id,role,seq_num,created_at,content_json,meta_json);
                CREATE TABLE run_event_log(run_id,ts,event_type,event_data);
                CREATE TABLE agent_checkpoints(session_id,messages_json);
                INSERT INTO agent_checkpoints VALUES ('private','[{"kind":"COMPACT_OMISSION","uuid":"private"}]');
            """)
            def put(seq, role, block):
                stamp = f"1970-01-01T00:00:0{seq}+00:00"
                db.execute("INSERT INTO messages VALUES ('private',?,?,?,?,NULL)",
                           (role, seq, stamp, json.dumps([block])))

            def transaction(seq, key, name, text, error, altered=False):
                put(seq, "assistant", dict(type="tool_use", id=key, name=name,
                                          input=dict(run_in_background=True, prompt="private")))
                put(seq + 1, "user", dict(type="tool_result", tool_use_id=key, content=text, is_error=error))
                size, digest = full_fingerprint(text)
                data = dict(toolName=name, isError=error, outputLength=size,
                            outputFingerprint="wrong" if altered else digest)
                db.execute("INSERT INTO run_event_log VALUES ('r',?,'tool_finished',?)",
                           (seq * 1000 + 100, json.dumps(dict(toolUseId=key, data=data))))

            transaction(1, "a", "Agent", "Agent launched in background.\nAgent ID: agent-aabbccdd\nprivate", False)
            transaction(3, "b", "private", "private ❌", True)
            transaction(6, "c", "private", "private", False)
            transaction(8, "d", "private", "private", True, altered=True)
            line = b"1970-01-01 08:00:05.000 INFO rid=r ContextCompactor - Summary accepted: model=private, finish=stop, usage=private\n"
            path = Path(scratch) / "app.log.gz"
            path.write_bytes(gzip.compress(line + line + line.replace(b"accepted", b"local selection")))
            broken = Path(scratch) / "broken.log.gz"
            broken.write_bytes(gzip.compress(line)[:-3])
            length, digest = full_fingerprint("private")
            data = dict(childSessionId="subagent-agent-aabbccdd", agentId="private",
                        promptLength=length, promptFingerprint=digest)
            timeline = [
                ("r", "subagent_started", dict(data, occurredAt="1970-01-01T00:00:01+00:00")),
                ("r", "subagent_completed", dict(data, occurredAt="1970-01-01T00:00:11+00:00")),
            ]
            db.execute("INSERT INTO messages VALUES ('private','user',15,?,?,?)", (
                "1970-01-01T00:00:09+00:00", json.dumps([dict(type="text", text="private correction")]),
                json.dumps({"internalContinuation": True})))
            report = semantics_report(db, [broken, path], datetime.fromisoformat, timeline)
            self.assertNotIn("private", json.dumps(report))
            self.assertFalse(report["userTextHints"])
            self.assertEqual(report["backgroundFamilies"]["all"]["noCandidate"], 1)
            logs = report["summaryLocalUtcPlus8"]
            self.assertEqual((logs["acceptedLines"], logs["acceptedInRun"], logs["omissionInRun"]), (2, 1, 1))
            self.assertEqual(logs["unreadableFiles"], 1)
            self.assertEqual(report["checkpointMarkers"]["omission"]["records"], 1)
            self.assertEqual(report["verifiedReceipts"]["childEndedAfterParent"], 1)
            self.assertEqual(report["verifiedReceipts"]["launchParentToChildStatus"], {"cancelled->other": 1})
            self.assertEqual(report["agentTiming"]["background"]["receiptSavedBeforeChildTerminal"], 1)
            self.assertEqual(report["perAcceptance"]["sameToolLaterSucceeded"], 1)
            self.assertEqual(report["longRunVerifiedReceipts"], {"success": 2, "error": 1})

    def test_java_lengths_are_utf16_and_prefix_only_evidence_is_excluded(self):
        self.assertEqual(full_fingerprint("😀")[0], 2)
        self.assertIsNone(full_fingerprint("😀" * 8193))

    def test_distinct_attempts_and_crossing_transactions_are_not_between_same_run_cuts(self):
        runs = {"r": Run("s", None, 0, 10, "completed"), "retry": Run("s", None, 11, 19, "completed")}
        child = Run("internal", "r", 3, 7, "failed")
        rows = [Receipt(1, 4, "Read", True, "a", None), Receipt(3, 4, "Agent", False, "b", child),
                Receipt(5, 6, "Bash", True, "c", None), Receipt(7, 8, "Bash", False, "d", None)]
        report = consecutive_summaries(
            [("retry", 15), ("r", 9), ("r", 2)],
            {"r": rows, "retry": [Receipt(12, 13, "Bash", False, "c", None)]},
            runs, {"s": [(10, True, True)]})
        self.assertEqual(report["sameRun"], 1)
        self.assertEqual(report["steeringAndCorrectionBlocks"], 1)
        middle = report["sameRunIntervals"]
        self.assertEqual((middle["errors"], middle["successes"]), (1, 2))
        self.assertEqual(middle["errorsWithLaterSameToolSuccess"], 1)
        self.assertEqual(middle["errorsWithLaterSameArgumentsSuccess"], 0)
        self.assertEqual(middle["launchThenChildFailure"], 1)

    def test_closed_checkpoint_can_precede_a_write_after_parent_terminal(self):
        def stamp(t):
            return datetime.fromtimestamp(int(t), timezone.utc)
        runs = {"parent": Run("p", None, stamp(0), stamp(3), "completed"),
                "child": Run("s", "parent", stamp(1), stamp(9), "interrupted")}
        with closing(sqlite3.connect(":memory:")) as db:
            db.executescript("""
                CREATE TABLE run_envelopes(id,session_id,parent_run_id,status);
                INSERT INTO run_envelopes VALUES ('parent','p',NULL,'completed'),('child','s','parent','interrupted');
                CREATE TABLE run_event_log(run_id,seq,ts,event_type,event_data);
                CREATE TABLE agent_checkpoints(session_id,run_id,seq,created_at,messages_json);
            """)
            checkpoint = [dict(content=[dict(type="tool_use", id="a"), dict(type="tool_result", tool_use_id="a")])]
            db.execute("INSERT INTO agent_checkpoints VALUES ('s','s',1,2,?)", (json.dumps(checkpoint),))
            for seq, (key, tool, kind) in enumerate([
                ("b", "Edit", "started"), ("b", "Edit", "finished"), ("c", "Bash", "started"),
                ("c", "Bash", "finished"), ("d", "Agent", "started"),
            ], 4):
                data = dict(toolName=tool, executionStatus="succeeded", isError=False,
                            effectState="applied" if tool == "Edit" else "unknown")
                db.execute("INSERT INTO run_event_log VALUES ('child',?,?,?,?)",
                           (seq, seq * 1000, "tool_" + kind, json.dumps(dict(toolUseId=key, data=data))))
            report = interruption_evidence(db, runs, stamp)
            self.assertEqual(report["child"]["appliedWritesStartedAfterParent"], 1)
            self.assertEqual(report["child"]["bashSucceededEffectUnknown"], 1)
            self.assertEqual(report["child"]["agentStartedOnly"], 1)
            self.assertEqual(report["checkpoints"]["laterFinishOutsideLatest"], 2)
            db.execute("INSERT INTO run_envelopes VALUES ('other','s','parent','completed')")
            self.assertFalse(interruption_evidence(db, runs, stamp)["checkpoints"])

    def test_synchronous_receipt_must_match_the_parent_attempt_and_a_unique_prompt(self):
        runs = {"p": Run("s", None, 0, 10, "completed"), "child": Run("c", "p", 1, 4, "failed")}
        start = dict(childSessionId="c", agentId="a", promptLength=8, promptFingerprint="h", occurredAt=1)
        end = dict(start, occurredAt=4, status="max_turns")
        events = [("p", "subagent_started", start), ("p", "subagent_failed", end)]
        prompts = {("s", (8, "h")): ["key"]}
        agents = {("p", "key"): (False, 4, 5, True)}
        def count():
            return agent_timing(events, runs, prompts, agents, int)["synchronous"]
        self.assertEqual(count()["maxTurnsWithError"], 1)
        self.assertEqual(count()["toolFinishedBeforeChildTerminal"], 0)
        prompts["s", (8, "h")].append("ambiguous")
        self.assertFalse(count())
        prompts["s", (8, "h")].pop()
        agents["other", "key"] = agents.pop(("p", "key"))
        self.assertFalse(count())


class FamilyEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.execute("CREATE TABLE messages(session_id,role,created_at,content_json,meta_json)")
        self.runs = {"p": Run("private", None, self.at(0), self.at(10), "interrupted")}
        self.rows, self.tracker, self.timeline = [], defaultdict(set), []

    @staticmethod
    def at(t):
        return datetime.fromtimestamp(t, timezone.utc)

    def launch(self, agent, start, end, status="completed"):
        child = Run("subagent-" + agent, "p", self.at(start), self.at(end), status)
        row = Receipt(self.at(1), self.at(2), "Agent", False, "private", child, self.at(1.5))
        self.runs[agent] = child
        self.rows.append(row)
        return "p", child.session

    def inject(self, when, agents, meta=None, session="private", prefix=""):
        text = prefix + RESULT_HEADER + "".join(
            f"### Agent: {agent}\nStatus: completed\nOutput:\nprivate\n\n" for agent in agents)
        self.db.execute("INSERT INTO messages VALUES (?, 'user', ?, ?, ?)",
                        (session, when, json.dumps([dict(type="text", text=text)]), json.dumps(meta)))

    def report(self):
        report = background_families(self.db, self.runs, {"p": self.rows}, self.tracker, self.timeline,
                                     self.at, {"p"})
        for token in ("private", "agent-", "request-secret"):
            self.assertNotIn(token, json.dumps(report))
        return report

    def test_unique_launch_time_bounds_and_different_evidence_strengths(self):
        a, b, c = "agent-1234abcd", "agent-aabbccdd", "agent-abcdef00"
        self.launch(a, 3, 4)
        self.launch(b, 4, 7)
        self.launch(c, 6, 12, "interrupted")
        self.inject(7.5, [a, b], {"internalContinuation": True})
        self.inject(13, [c], {"internalContinuation": True})
        self.timeline = [("p", "llm_call_" + kind, dict(occurredAt=t, requestId="request-secret"))
                         for t, kind in [(8, "started"), (9, "completed")]]
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "app.log"
            line = (b"1970-01-01 08:00:05.000 INFO BackgroundAgentTracker - Background agent terminal: "
                    b"agentId=agent-1234abcd, parentRunId=p, status=completed\n")
            path.write_bytes(line * 2 + line.replace(b"parentRunId=p", b"parentRunId=other"))
            summary_log([path], self.runs, set(), self.tracker)
        report = self.report()
        stats = report["all"]
        self.assertEqual((stats["launches"], stats["maxConcurrent"]), (3, 2))
        self.assertEqual(report["overlapping"], report["interruptedFamily"])
        self.assertEqual(report["longOrSummaryParent"]["partialCandidates"], 1)
        self.assertEqual(report["childTerminalAfterParentByStatus"], {"interrupted->interrupted": 1})
        self.assertEqual(report["noCandidateByStatus"], {"interrupted->interrupted": 1})
        self.assertEqual(report["continuationShape"]["outsideOrAmbiguousRun"], 1)
        self.assertEqual(stats["childSpansParentTerminal"], 1)
        self.assertEqual(stats["receiptBeforeChildStart"], 3)
        self.assertEqual(stats["receiptBeforeChildTerminal"], 3)
        self.assertEqual(stats["withMarkedCandidate"], 2)
        self.assertEqual(stats["candidateThenCompletedCall"], 2)
        self.assertEqual(stats["markedFirstWithTrackerThenCompletedCall"], 1)
        self.assertEqual(stats["uniqueTrackerTerminal"], 1)
        self.timeline.append(("p", "llm_call_failed", dict(occurredAt=9, requestId="request-secret")))
        self.assertEqual(self.report()["all"]["candidateThenCompletedCall"], 0)

    def test_duplicates_conflicting_metadata_nested_text_and_cross_run_collisions(self):
        a, b, c = "agent-1234abcd", "agent-aabbccdd", "agent-abcdef00"
        self.launch(a, 1, 3)
        key = self.launch(b, 3, 5)
        self.tracker[key].update([(self.at(5.1), "completed"), (self.at(5.2), "failed")])
        self.launch(c, 5, 7)
        self.rows.append(self.rows[-1])
        self.inject(4, [a, a])
        self.inject(4, [a], prefix="quoted\n")
        self.inject(4, [a], {"internalContinuation": True, "steering": True})
        self.inject(5, [b])
        self.inject(6, [a])
        self.inject(6, [b], {"internalContinuation": True})
        self.inject(7, [b], {"internalContinuation": True})
        self.inject(8, [a], {"internalContinuation": True}, session="elsewhere")
        self.inject(9, [a])
        self.runs["other"] = Run("private", None, self.at(8), self.at(11), "completed")
        report = self.report()
        stats, shape = report["all"], report["continuationShape"]
        self.assertEqual(report["coverage"]["ambiguousLaunches"], 2)
        self.assertEqual(stats["maxConcurrent"], 1)
        self.assertEqual(stats["multipleCandidateMessages"], 1)
        self.assertEqual(stats["multipleMarkedMessages"], 1)
        self.assertEqual(stats["oneUnmarkedCandidate"], 1)
        self.assertEqual(stats["multipleTrackerTerminals"], 1)
        self.assertEqual(shape["repeatedIdsInMessage"], 1)
        self.assertEqual(shape["outsideOrAmbiguousRun"], 2)
        self.assertEqual(shape["contradictoryMetadata"], 1)
        self.assertEqual(shape["notStrictlyAfterReceiptAndTerminal"], 1)


if __name__ == "__main__":
    unittest.main()
