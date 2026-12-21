"""Synthetic, offline tests for the optional transport audit."""
from contextlib import closing
import gzip
import json
from pathlib import Path
import runpy
import sqlite3
from tempfile import TemporaryDirectory
import unittest

audit = runpy.run_path(str(Path(__file__).with_name("audit-session-shapes.py")))["audit"]


def attempt(second, run, request, number, phase, outcome, extra=""):
    return (f"2026-01-01 08:00:0{second}.000 INFO [worker] [sid=- rid={run} prid=-] "
            "llm.StreamTransportAttempt - LLM transport attempt finished: "
            f"callId={request}, attemptId=private-{number}, phase={phase}, outcome={outcome}, "
            f"upstreamRequestId=private-provider, {extra}\n").encode()


class TransportAuditTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.logs = self.root / "log"
        self.logs.mkdir()
        self.db = self.root / "backend/.ai-code-assistant/data.db"
        self.db.parent.mkdir(parents=True)
        with closing(sqlite3.connect(self.db)) as db:
            db.executescript("""
                CREATE TABLE sessions(id);
                CREATE TABLE messages(session_id, role, content_json, seq_num);
                CREATE TABLE file_snapshots(session_id, message_id, file_path, content);
                CREATE TABLE run_event_log(run_id, event_type, event_data);
                CREATE TABLE run_envelopes(id, parent_run_id, status, exit_reason, session_id,
                    turn_count, tool_call_count, model, started_at, terminal_at);
                INSERT INTO run_envelopes VALUES
                    ('private-root', NULL, 'failed', 'internal_error', 'private-chat', 2, 0, 'private-model',
                     '2026-01-01T00:00:00Z', '2026-01-01T00:31:00Z'),
                    ('private-child', 'private-root', 'failed', 'deadline_exceeded', 'private-child', 1, 0, '',
                     '2026-01-01T00:00:00Z', '2026-01-01T00:30:00Z');
            """)

    def test_complete_archives_only_deduplication_and_run_local_retries(self):
        first = attempt(1, "private-root", "private-q", 1, "response", "failed", "status=500")
        retry = attempt(2, "private-root", "private-q", 2, "response", "completed")
        cancelled = attempt(3, "private-child", "private-q", 3, "response", "cancelled")
        unrelated = attempt(4, "private-root", "private-other", 4, "private-phase", "private-outcome")
        truncated = attempt(5, "private-root", "private-cut", 5, "response", "completed")
        (self.logs / "app-1.log.gz").write_bytes(gzip.compress(first + truncated)[:-5])
        (self.logs / "app-2.log.gz").write_bytes(gzip.compress(retry + cancelled))
        (self.logs / "app.log").write_bytes(first + retry + unrelated)
        events = [
            ("private-root", "llm_call_completed", dict(requestId="private-q", attemptCount=2,
                inputTokens=100, outputTokens=20, cacheReadInputTokens=60, cacheCreationInputTokens=10)),
            ("private-child", "llm_call_failed", dict(requestId="private-q", attemptCount=1,
                occurredAt="2026-01-01T00:29:59.900Z", errorType="private-error")),
            ("private-child", "run_termination_summary", dict(quiescent=True, occurredAt="2026-01-01T00:30:00.100Z")),
        ]
        (self.logs / "observability-events.log").write_text("".join(
            json.dumps(dict(runId=run, eventType=kind, data=data)) + "\n" for run, kind, data in events))
        result = audit(self.root, transport=True)
        self.assertNotIn("private", json.dumps(result))
        report = result.pop("transport")
        self.assertEqual(result, audit(self.root))
        self.assertEqual((report["completeFiles"], report["unreadableFiles"]), (2, 1))
        self.assertEqual((report["matched"]["attempts"], report["duplicateAttempts"]), (4, 1))
        self.assertEqual(report["reported"]["retryFirstToLast"], {"http500->completed": 1})
        self.assertEqual(report["attemptCountMismatch"], 0)
        self.assertEqual(report["internalErrorFailures"]["requests"], 0)
        self.assertEqual(report["internalErrorLastAttemptByRun"], {"other": 1})
        self.assertEqual(report["deadlineTiming"]["summaryWithinSecondAfterFailure"], 1)
        self.assertEqual(report["deadlineTiming"]["runsWithCancelledRequest"], 1)
        self.assertEqual(report["completedUsage"]["inputTokens"], 100)
        self.assertEqual(report["completedUsage"]["withBoth"], 1)

    def test_distinguishes_request_write_from_response_progress_and_event_order(self):
        root = "private-root"
        (self.logs / "app.log").write_bytes(
            attempt(1, root, "private-q", 1, "request_started", "response_interrupted", "requestBodyState=failed")
            + attempt(2, root, "private-x", 2, "request_started", "response_interrupted", "requestBodyState=completed")
            + attempt(3, root, "private-y", 3, "response", "failed", "status=200, events=0, receivedBytes=100")
            + attempt(4, root, "private-z", 4, "response", "failed", "status=200, events=2, receivedBytes=100"))
        # The logical failure was recorded after the DB terminal state. Never
        # infer timing from file order or from the application's local clock.
        with (self.logs / "observability-events.log").open("w") as stream:
            for kind, stamp in (("llm_call_failed", "00:31:01"), ("llm_call_started", "00:30:59")):
                data = dict(requestId="private-q", attemptCount=1, occurredAt=f"2026-01-01T{stamp}Z")
                print(json.dumps(dict(runId=root, eventType=kind, data=data)), file=stream)
        report = audit(self.root, transport=True)["transport"]
        self.assertEqual(report["matched"]["attemptStages"], dict(
            interruptedDuringWrite=1, interruptedAfterWrite=1, http200FailureBytesOnly=1, http200FailureWithEvents=1))
        self.assertEqual(report["internalErrorFailures"]["attemptStages"], {"interruptedDuringWrite": 1})
        self.assertEqual(report["internalErrorFailureTiming"]["atOrAfterStart"], 1)
        self.assertEqual(report["internalErrorFailureTiming"]["atOrBeforeTerminal"], 0)

    def test_rejects_app_symlink_only_when_opted_in_and_always_rejects_open_database(self):
        (self.logs / "app.log").symlink_to(self.db)
        self.assertNotIn("transport", audit(self.root))
        with self.assertRaisesRegex(SystemExit, "regular source"):
            audit(self.root, transport=True)
        Path(str(self.db) + "-wal").touch()
        with self.assertRaisesRegex(SystemExit, "sidecar"):
            audit(self.root)

    def test_snapshot_proof_is_scoped_to_one_child_run_tool_operation_and_path(self):
        with closing(sqlite3.connect(self.db)) as db:
            db.executescript("""
                ALTER TABLE sessions ADD COLUMN metadata_json;
                ALTER TABLE file_snapshots ADD COLUMN operation;
                ALTER TABLE file_snapshots ADD COLUMN created_at;
                ALTER TABLE run_event_log ADD COLUMN seq;
                CREATE TABLE artifact_manifests(manifest_id,run_id,session_id);
                CREATE TABLE artifact_entries(manifest_id,tool_use_id,canonical_path,operation);
                INSERT INTO sessions VALUES ('private-child','{"type":"subagent","parent_session_id":"private-chat"}');
                INSERT INTO artifact_manifests VALUES ('m','private-child','private-child');
                INSERT INTO artifact_entries VALUES ('m','one','private-path','modified');
            """)
            for tool in ("one", "other-run", "wrong-path", "duplicate", "duplicate"):
                db.execute("INSERT INTO file_snapshots VALUES ('private-child',?,'private-path','','edit',"
                           "'2026-01-01T00:01:00Z')", (tool,))
            for tool in ("one", "other-run", "wrong-path", "duplicate"):
                run = "private-root" if tool == "other-run" else "private-child"
                data = dict(toolName="Edit", executionStatus="succeeded", isError=False, effectState="applied",
                            filePath="wrong" if tool == "wrong-path" else "private-path")
                for seq, kind in enumerate(("tool_started", "tool_finished")):
                    db.execute("INSERT INTO run_event_log VALUES (?,?,?,?)",
                               (run, kind, json.dumps(dict(toolUseId=tool, data=data)), seq))
            db.commit()
        result = audit(self.root, snapshots=True, transport=True)
        self.assertNotIn("private", json.dumps(result))
        report = result["batches"].pop("snapshotEvidence")
        self.assertEqual(result, audit(self.root, transport=True))
        self.assertEqual(report["singleChildRun"], 5)
        self.assertEqual(report["confirmedEdit"], 1)
        self.assertEqual(report["toolEvidence"], dict(
            eventsAndManifest=1, runOnly=1, conflicting=1, ambiguousOrIncomplete=2))


if __name__ == "__main__":
    unittest.main()
