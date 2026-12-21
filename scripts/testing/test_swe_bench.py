"""Local contract tests. No active server, credentials or project required."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import swe_bench as swe


class AdapterTests(unittest.TestCase):
    def setUp(self):
        base = TemporaryDirectory()
        self.addCleanup(base.cleanup)
        self.root = Path(base.name).resolve()
        self.args = SimpleNamespace(
            workspace=self.root / "work", output=self.root / "out",
            dataset=self.root / "data.jsonl", predictions=self.root / "predictions.jsonl",
            instance="repo__case-42", project="p", model="fixture", turns=8, timeout=60,
            execute=True, port=8082, logs=self.root / "logs",
        )
        self.args.workspace.mkdir()
        self.row = dict(instance_id=self.args.instance, repo="example/repo", base_commit="a" * 40,
                        problem_statement="Fix a typo", created_at="2024-01-01",
                        test_patch="GOLD", patch="GOLD", hints_text="GOLD")
        self.args.dataset.write_text(json.dumps(self.row) + "\n")
        self.cases = swe.dataset(self.args.dataset)
        self.case = self.cases[self.args.instance]
        self.projects = [{"id": "p", "workspaceRoot": str(self.args.workspace)}]

    def test_only_prompt_inputs(self):
        payload = swe.request(self.case, self.args, "test")
        self.assertNotIn("GOLD", json.dumps(payload))
        self.assertEqual(set(payload["tools"]), {"ListDir", "Glob", "Grep", "Read", "Edit", "Write"})
        self.assertTrue(payload["noSession"])
        for key in ("../escape", self.args.instance):
            with self.subTest(key=key), self.args.dataset.open("a") as stream:
                stream.write(json.dumps(dict(self.row, instance_id=key)) + "\n")
            with self.assertRaises(ValueError):
                swe.dataset(self.args.dataset)
            self.args.dataset.write_text(json.dumps(self.row) + "\n")

    @patch.object(swe, "api")
    @patch.object(swe, "checkout")
    @patch.object(swe, "git", return_value=b"")
    def test_preflight_and_project_identity(self, git, checkout, api):
        self.args.execute = False
        self.assertFalse(swe.run(self.args, self.cases)["submitted"])
        api.assert_not_called()
        self.args.execute = True
        api.return_value = [{"id": "p", "workspaceRoot": str(self.root)}]
        with self.assertRaisesRegex(ValueError, "authorized"):
            swe.run(self.args, self.cases)
        self.assertFalse(self.args.output.exists())
        git.return_value = b"?? untracked"
        with self.assertRaisesRegex(ValueError, "clean"):
            swe.run(self.args, self.cases)
        self.assertEqual(api.call_count, 1)

    @patch.object(swe, "api")
    @patch.object(swe, "checkout")
    @patch.object(swe, "git", return_value=b"")
    def test_unknown_request_cannot_be_repeated_or_collected(self, git, checkout, api):
        api.side_effect = [self.projects, TimeoutError()]
        with self.assertRaises(TimeoutError):
            swe.run(self.args, self.cases)
        with self.assertRaisesRegex(ValueError, "existing"):
            swe.run(self.args, self.cases)
        self.assertEqual(api.call_count, 2)
        with self.assertRaisesRegex(ValueError, "unresolved"):
            swe.collect(self.args, self.cases)

    @patch.object(swe, "checkout")
    def test_extra_files_do_not_disappear_from_review(self, checkout):
        git = swe.git
        name = "模块 with space.py"
        (self.args.workspace / name).write_text("print(42)\n")
        files = {"new": name, "ignored": ""}

        def inspect(root, command, *args, **kwargs):
            if command == "diff":
                if "--no-index" in args:
                    return git(root, command, *args, **kwargs)
                return b""
            self.assertEqual(command, "ls-files")
            path = files["ignored" if "--ignored" in args else "new"]
            return path.encode() + b"\0" if path else b""

        with patch.object(swe, "git", side_effect=inspect):
            self.assertIn("+print(42)", swe.patch(self.args.workspace, self.case))
            files["ignored"] = "ignored.log"
            with self.assertRaisesRegex(ValueError, "ignored"):
                swe.patch(self.args.workspace, self.case)
            files["ignored"] = ""
            for path in ("tests/helper.py", "test_helper.py", ".hidden.py", "notes.md"):
                files["new"] = path
                with self.assertRaisesRegex(ValueError, "manual review"):
                    swe.patch(self.args.workspace, self.case)

    @patch.object(swe, "api")
    @patch.object(swe, "checkout")
    @patch.object(swe, "git", return_value=b"")
    @patch.object(swe, "patch", return_value="diff --git a/x.py b/x.py\n")
    def test_receipt_round_trip_and_evidence(self, diff, git, checkout, api):
        api.side_effect = [self.projects, dict(
            error=None, runId="r", sessionId="s", stopReason="end_turn", toolCalls=[],
            usage={}, usageComplete=False, costUsd=None)]
        summary = swe.run(self.args, self.cases)
        self.assertEqual(summary["runId"], "r")
        result = swe.collect(self.args, self.cases)
        self.assertEqual(result["missing"], 0)
        with self.assertRaises(FileExistsError):
            swe.collect(self.args, self.cases)
        receipt = self.args.output / (self.case.key + ".json")
        obj = json.loads(receipt.read_text())
        obj["prediction"]["model_patch"] = "tampered"
        receipt.write_text(json.dumps(obj))
        with self.assertRaisesRegex(ValueError, "mismatch"):
            swe.collect(self.args, self.cases)
        folder = self.args.logs / self.case.key
        folder.mkdir(parents=True)

        def check(state):
            report = swe.report(self.args, self.cases)
            self.assertEqual(report["counts"], {state: 1})
            self.assertEqual(report["byRepo"]["example/repo"], report["byYear"]["2024"])

        check("missingEvidence")
        (folder / "patch.diff").write_text(diff.return_value)
        def status(applied, resolved):
            (folder / "report.json").write_text(json.dumps({
                self.case.key: {"resolved": resolved, "patch_successfully_applied": applied}}))
        status(False, False)
        check("applyFailed")
        status(True, True)
        check("missingEvidence")
        (folder / "test_output.txt").write_text("example")
        check("resolved")
        status(True, False)
        check("unresolved")
        status(True, "false")
        check("invalidReport")
        (folder / "patch.diff").write_text("unrelated")
        check("patchMismatch")
        self.assertEqual(swe.outcome(self.case, {}, self.args.logs), "missingPrediction")
        self.assertEqual(swe.outcome(self.case, {self.case.key: ""}, self.args.logs), "emptyPatch")
