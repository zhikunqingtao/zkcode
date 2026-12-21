"""Opt in with ZK_E2E_SERVER_BINARY pointing to a trusted local zk-server."""
import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
from threading import Thread
import time
from types import SimpleNamespace
import unittest

import swe_bench as swe


class ScriptedModel(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["content-length"])))
        names = {tool["function"]["name"] for tool in request.get("tools", [])}
        if (names != {"ListDir", "Glob", "Read", "Write", "Edit", "Grep"}
                or "SECRET_GOLD" in json.dumps(request)):
            self.send_error(400)
            return
        done = any(m.get("role") == "tool" for m in request["messages"])
        arguments = {"file_path": "swe_sample.py", "content": "print(42)\n"}
        delta = {"content": "File created."} if done else {"tool_calls": [{
            "index": 0, "id": "write_demo", "type": "function",
            "function": {"name": "Write", "arguments": json.dumps(arguments)},
        }]}
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for event in (
            {"choices": [{"delta": delta, "finish_reason": None}]},
            {"choices": [{"delta": {}, "finish_reason": "stop" if done else "tool_calls"}],
             "usage": {"prompt_tokens": 100, "completion_tokens": 10}},
        ):
            self.wfile.write(("data: " + json.dumps(event) + "\n\n").encode())
        self.wfile.write(b"data: [DONE]\n\n")


def environment(repo, directory, work, port, provider_port):
    base = f"http://127.0.0.1:{provider_port}/v1"
    return dict(
        HOME=str(directory / "home"), TMPDIR=str(directory), PATH=os.environ["PATH"],
        NO_PROXY="127.0.0.1,localhost", ZK_HOST="127.0.0.1", ZK_PORT=str(port),
        ZK_CORS_ALLOWED_ORIGINS=f"http://127.0.0.1:{port}",
        ZK_DB_PATH=str(directory / "runtime.db"), ZK_DEV_ALLOW_DEMO_CREDENTIAL="0",
        ZK_DEMO_CREDENTIAL_DB=str(repo / "configuration/bootstrap/demo-credentials.db"),
        ZK_DEFAULT_MODEL="dashscope/qwen4-max", ZK_LLM_API_KEY="local-fixture-token",
        ZK_LLM_BASE_URL=base, LLM_PROVIDER_DASHSCOPE_API_KEY="local-fixture-token",
        LLM_PROVIDER_DASHSCOPE_BASE_URL=base, LLM_PROVIDER_DASHSCOPE_MODELS="dashscope/qwen4-max",
        LLM_PROVIDER_DASHSCOPE_TOKEN_PLAN_API_KEY="local-fixture-token",
        LLM_PROVIDER_DASHSCOPE_TOKEN_PLAN_BASE_URL=base,
        LLM_PROVIDER_DASHSCOPE_TOKEN_PLAN_MODELS="qwen4-max",
        ZK_WORKSPACE_ALLOWED_ROOTS=str(work), ZK_WORKSPACE_DEFAULT_ROOT=str(directory / "default"),
        ZK_SNAPSHOT_DIR=str(directory / "snapshots"), ZK_SCRATCHPAD_SYSTEM_ROOT=str(directory / "scratch"),
        MCP_REGISTRY_PATH=str(directory / "mcp.json"), ZK_LOG_FILE=str(directory / "test.jsonl"),
        ZK_STATIC_DIR=str(repo / "crates/zk-server/resources/static"), ZK_PYTHON_ENABLED="false",
        ZK_PYTHON_UDS=str(directory / "disabled.sock"), ZK_AGENT_ENABLED="false",
        ZK_AGENT_WRITE_ENABLED="false", ZK_WORKTREE_ENABLED="false", ZK_SWARM_ENABLED="false",
    )


def stop(process):
    process.terminate()
    try:
        process.wait(timeout=20)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
        raise


@unittest.skipUnless(os.getenv("ZK_E2E_SERVER_BINARY"), "requires a locally built server")
class RealServerTest(unittest.TestCase):
    def test_local_model_produces_patch_without_index_changes(self):
        repo = Path(__file__).resolve().parents[2]
        binary = Path(os.environ["ZK_E2E_SERVER_BINARY"]).resolve(strict=True)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        directory = Path(temp.name).resolve()
        work = directory / "checkout"
        for name in ("default", "home", "snapshots"):
            (directory / name).mkdir()
        subprocess.run(["git", "-c", "core.hooksPath=/dev/null", "clone", "--quiet",
                        "--no-hardlinks", "--local", str(repo), str(work)], check=True,
                       env={"PATH": os.environ["PATH"], "HOME": str(directory / "home")},
                       timeout=60)
        base = swe.git(work, "rev-parse", "HEAD").decode().strip()
        index = work / ".git/index"
        before = hashlib.sha256(index.read_bytes()).digest()
        provider = ThreadingHTTPServer(("127.0.0.1", 0), ScriptedModel)
        self.addCleanup(provider.server_close)
        Thread(target=provider.serve_forever, daemon=True).start()
        self.addCleanup(provider.shutdown)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        process = subprocess.Popen(
            [str(binary)], cwd=directory,
            env=environment(repo, directory, work, port, provider.server_port),
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(stop, process)
        for _ in range(100):
            self.assertIsNone(process.poll(), "fixture server exited")
            try:
                projects = swe.api(port, "/api/projects", 2)
                break
            except OSError:
                time.sleep(0.15)
        else:
            self.fail("fixture server did not start")
        self.assertEqual(projects, [])
        conn = HTTPConnection("127.0.0.1", port, timeout=5)
        self.addCleanup(conn.close)
        conn.request("POST", "/api/projects", json.dumps(dict(name="demo", workspaceRoot=str(work))),
                     {"Origin": f"http://127.0.0.1:{port}", "Content-Type": "application/json"})
        self.assertEqual(conn.getresponse().status, 201)
        project = next(p["id"] for p in swe.api(port, "/api/projects", 5) if p["workspaceRoot"] == str(work))
        args = SimpleNamespace(workspace=work, port=port, model="dashscope/qwen4-max", project=project,
                               dataset=directory / "data.jsonl", output=directory / "out",
                               predictions=directory / "predictions.jsonl", instance="example__case-1",
                               timeout=30, execute=True, turns=8)
        args.dataset.write_text(json.dumps(dict(instance_id=args.instance, repo="example/case",
                                                base_commit=base, patch="SECRET_GOLD",
                                                problem_statement="Write print(42) to swe_sample.py.")))
        cases = swe.dataset(args.dataset)
        result = swe.run(args, cases)
        self.assertEqual((result["toolCalls"], result["toolErrors"]), (1, 0))
        self.assertEqual(swe.collect(args, cases)["missing"], 0)
        self.assertIn("+print(42)", json.loads(args.predictions.read_text())["model_patch"])
        self.assertEqual(before, hashlib.sha256(index.read_bytes()).digest())
        self.assertEqual(base, swe.git(work, "rev-parse", "HEAD").decode().strip())
