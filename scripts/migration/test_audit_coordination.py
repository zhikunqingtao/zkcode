"""Synthetic coordination traces. No local application database or server needed."""
from contextlib import closing
from datetime import datetime
import json
import sqlite3
import unittest

from audit_coordination import BatchOrder, ToolPair, compare_batches, coordination_report, recovery_summary


def declare(order, session, *ids):
    order.observe(session, "assistant", [dict(type="tool_use", id=i, name="Agent") for i in ids])


def settle(order, session, *ids):
    order.observe(session, "user", [dict(type="tool_result", tool_use_id=i) for i in ids])


class CoordinationTests(unittest.TestCase):
    def test_reordered_duplicate_missing_and_cross_session_receipts(self):
        order = BatchOrder()
        declare(order, "s", "a", "b")
        settle(order, "s", "b", "a")
        declare(order, "s", "c", "d")
        settle(order, "s", "c", "c", "d")
        declare(order, "s", "e", "f")
        settle(order, "other", "e", "f")
        declare(order, "other", "g", "g")
        order.flush()
        self.assertEqual(order.counts["completeUnique"], 1)
        self.assertEqual(order.counts["reordered"], 1)
        self.assertEqual(order.counts["duplicateBatches"], 1)
        self.assertEqual(order.counts["agentOnlyWithoutResults"], 1)
        self.assertEqual(order.counts["missingResults"], 2)
        self.assertEqual(order.counts["ambiguousDeclarations"], 1)

    def test_never_links_mixed_runs_or_reused_declarations(self):
        order = BatchOrder()
        declare(order, "s", "a", "b")
        settle(order, "s", "a", "b")
        order.flush()
        pair = ToolPair("r1", "Agent", 1, 2, 1, 2)
        pairs = {("s", "a"): pair, ("s", "b"): pair._replace(run="r2")}
        self.assertEqual(compare_batches(order, pairs)["all"]["batches"], 0)
        pairs["s", "b"] = pair._replace(start=2, end=4, start_seq=3, end_seq=4)
        self.assertEqual(compare_batches(order, pairs)["all"]["batches"], 1)
        declare(order, "s", "b")
        self.assertEqual(compare_batches(order, pairs)["all"]["batches"], 0)

    def test_half_open_child_intervals_and_out_of_order_finish_events(self):
        order = BatchOrder()
        declare(order, "private-session", "a", "b")
        settle(order, "private-session", "a", "b")
        with closing(sqlite3.connect(":memory:")) as db:
            db.executescript("""
                CREATE TABLE run_envelopes(id,session_id,parent_run_id,started_at,terminal_at,status,
                    turn_count,tool_call_count);
                INSERT INTO run_envelopes VALUES
                    ('r','private-session',NULL,'1970-01-01T00:00:00+00:00','1970-01-01T00:00:10+00:00','cancelled',100,2),
                    ('x','sx','r','1970-01-01T00:00:01+00:00','1970-01-01T00:00:04+00:00','completed',1,1),
                    ('y','sy','r','1970-01-01T00:00:04+00:00','1970-01-01T00:00:11+00:00','private-status',1,1);
                CREATE TABLE run_event_log(run_id,seq,event_type,ts,event_data);
            """)
            for seq, (run, tool, kind, stamp) in enumerate([
                ("r", "a", "started", 10), ("r", "b", "started", 12),
                ("r", "b", "finished", 15), ("r", "a", "finished", 16),
                ("y", "b", "started", 10001), ("y", "b", "finished", 10001),
            ]):
                data = dict(toolName="Agent" if run == "r" else "private-tool", toolUseId=tool)
                db.execute("INSERT INTO run_event_log VALUES (?,?,?,?,?)",
                           (run, seq, "tool_" + kind, stamp, json.dumps(dict(data=data))))
            report = coordination_report(db, order, [], datetime.fromisoformat)
        self.assertNotIn("private", json.dumps(report))
        self.assertEqual(report["longRuns"]["runs"], 1)
        self.assertEqual(report["families"]["peakDistribution"], {1: 1})
        self.assertEqual(report["families"]["laterChildByStatus"], {"cancelled->other": 1})
        tools = report["toolEvents"]
        self.assertEqual(tools["childrenWithLateStarts"], {"cancelled": 1})
        self.assertEqual(tools["quality"]["sameMillisecond"], 1)
        self.assertEqual(tools["peaks"]["agent"]["maxPeak"], 2)
        self.assertEqual(tools["linkedBatches"]["withMultipleAgents"]["finishSeqReordered"], 1)
        self.assertEqual(report["batchOrder"]["reordered"], 0)

    def test_recovery_needs_the_same_failed_request_and_a_separate_completed_request(self):
        timeline = [
            ("r", "llm_call_failed", dict(occurredAt="1", requestId="q", statusCode=400)),
            ("r", "llm_recovery_attempted", dict(occurredAt="2", requestId="q", strategy="collapse_drain")),
            ("r", "context_compacted", dict(occurredAt="3", mode="context_collapse_drain", beforeTokens=20, afterTokens=5)),
            ("r", "llm_call_started", dict(occurredAt="4", requestId="other")),
            ("r", "llm_call_completed", dict(occurredAt="5", requestId="other")),
        ]
        def linked():
            result = recovery_summary(reversed(timeline), {"r", "another"}, set(), int)
            return result["recoveryCompactNextRequestCompleted"]
        self.assertEqual(linked(), 1)
        timeline[-1][2]["requestId"] = "q"
        self.assertEqual(linked(), 0)
        timeline[-1] = ("another", "llm_call_completed", dict(occurredAt="5", requestId="other"))
        self.assertEqual(linked(), 0)


if __name__ == "__main__":
    unittest.main()
