#!/usr/bin/env python3
"""Loopback tests using real Caddy and an isolated disposable upstream."""

import argparse
import base64
import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

sys.dont_write_bytecode = True
from start import HOST, check_backend, gateway

ORIGIN = "http://" + HOST
SERVER = None
UPGRADE = {
    "Connection": "Upgrade", "Upgrade": "websocket",
    "Sec-WebSocket-Version": "13",
    "Sec-WebSocket-Key": base64.b64encode(secrets.token_bytes(16)).decode(),
}


class Fixture(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def reply(self):
        if self.path == "/api/auth/status":
            body = json.dumps({"authMode": self.server.mode, "authenticated": True}).encode()
        elif self.headers.get("Upgrade", "").lower() == "websocket":
            self.server.handshake = self.headers
            key = self.headers["Sec-WebSocket-Key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
            self.send_response(101)
            self.send_header("Connection", "Upgrade")
            self.send_header("Upgrade", "websocket")
            self.send_header("Sec-WebSocket-Accept", base64.b64encode(hashlib.sha1(key.encode()).digest()).decode())
            self.end_headers()
            self.close_connection = True
            return
        else:
            body = json.dumps({"path": self.path, "headers": dict(self.headers)}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Set-Cookie", "fixture-only=1")
        self.send_header("Connection", "close")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = reply


def port():
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        return reservation.getsockname()[1]


def basic(password):
    return "Basic " + base64.b64encode(("mobile:" + password).encode()).decode()


class GatewayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory(prefix="zk mobile test ")
        cls.addClassCleanup(temp.cleanup)
        root = Path(temp.name)
        dist = root / "dist"
        (dist / "assets").mkdir(parents=True)
        (dist / "index.html").write_text("fixture app")
        (dist / "assets/app.js").write_text("fixture script")
        (dist / "hidden.txt").write_text("not part of bundle")
        cls.mock = ThreadingHTTPServer(("127.0.0.1", 0), Fixture)
        cls.mock.mode = "localhost"
        cls.addClassCleanup(cls.mock.server_close)
        cls.addClassCleanup(cls.mock.shutdown)
        threading.Thread(target=cls.mock.serve_forever, daemon=True).start()
        cls.entry = port()
        password = secrets.token_urlsafe(24)
        cls.auth = basic(password)
        cls.context = gateway(dist, password, cls.entry, cls.mock.server_port)
        cls.context.__enter__()
        cls.addClassCleanup(cls.context.__exit__, None, None, None)
        cls.root = root

    @classmethod
    def request(cls, path, method="GET", host=HOST, auth=True, origin=None, extra=None,
                entry=None, second_origin=False):
        conn = HTTPConnection("127.0.0.1", entry or cls.entry, timeout=4)
        try:
            conn.putrequest(method, path, skip_host=True)
            conn.putheader("Host", host)
            if auth:
                conn.putheader("Authorization", cls.auth)
            if origin is not None:
                conn.putheader("Origin", origin)
            if second_origin:
                conn.putheader("Origin", "null")
            for header, value in (extra or {}).items():
                conn.putheader(header, value)
            conn.endheaders()
            result = conn.getresponse()
            return result.status, result.headers, result.read()
        finally:
            conn.close()

    def test_all_routes_require_the_gateway_password(self):
        for path in ("/", "/assets/app.js", "/api/sessions", "/api/auth/token", "/ws"):
            for header in ({}, {"Authorization": basic("wrong")}, {"Authorization": "Bearer wrong"}):
                with self.subTest(path=path):
                    status, headers, _ = self.request(path, auth=False, extra=header)
                    self.assertEqual(status, 401)
                    self.assertEqual(headers.get("X-Frame-Options"), "DENY")

    def test_exact_browser_authority_and_origin(self):
        for host in ("127.0.0.1", "localhost:5273", "127.0.0.1:8082", "other.invalid:5273"):
            self.assertEqual(self.request("/", host=host, origin="http://" + host)[0], 403)
        for origin in ("https://" + HOST, "http://127.0.0.1", "http://127.0.0.1:5274",
                       "", "null", "http://other.invalid", ORIGIN + "/"):
            for path in ("/", "/api/sessions", "/ws"):
                self.assertEqual(self.request(path, origin=origin)[0], 403)
        self.assertEqual(self.request("/", origin=ORIGIN, second_origin=True)[0], 403)
        self.assertEqual(self.request("/", extra={"Sec-Fetch-Site": "cross-site"})[0], 403)
        for method in ("POST", "DELETE", "OPTIONS"):
            self.assertEqual(self.request("/api/sessions", method=method)[0], 403)

    def test_browser_bundle_and_spa_fallback(self):
        for path in ("/", "/session/detail", "/hidden.txt"):
            status, headers, body = self.request(path)
            self.assertEqual((status, body), (200, b"fixture app"))
            self.assertEqual(headers.get("X-Frame-Options"), "DENY")
            self.assertIn("frame-ancestors 'none'", headers.get("Content-Security-Policy", ""))
            self.assertEqual(headers.get("Cache-Control"), "no-store")
        self.assertEqual(self.request("/assets/app.js")[2], b"fixture script")

    def test_backend_guards_and_no_credentials_forwarded(self):
        for path in ("/api/auth/token", "/api/llm-keys", "/api/admin/status", "/api/admin/usage/summary", "/api/projects/directories",
                     "/api/files/pick", "/api/sessions/id/files/reveal", "/api/sessions/../auth/token",
                     "/api/sessions?token=fake", "/api/sessions?access_token=fake", "/mcp", "/ws/info"):
            self.assertEqual(self.request(path, origin=ORIGIN)[0], 403, path)
        self.assertEqual(self.request("/api/projects", method="POST", origin=ORIGIN)[0], 403)
        self.assertEqual(self.request("/api/sessions", extra={"X-Mcp-Context-Token": "fixture"})[0], 403)
        self.mock.mode = "lan_token"
        try:
            with self.assertRaises(RuntimeError):
                check_backend(self.mock.server_port)
        finally:
            self.mock.mode = "localhost"
        status, headers, body = self.request("/api/sessions?limit=1", method="POST", origin=ORIGIN,
            extra={"Forwarded": "spoof", "X-Forwarded-For": "spoof", "X-Forwarded-Host": "spoof",
                   "Cookie": "test=1", "X-Session-Id": "session"})
        self.assertEqual(status, 200)
        self.assertNotIn("Set-Cookie", headers)
        self.assertEqual(json.loads(body)["path"], "/api/sessions?limit=1")
        upstream = {k.lower(): v for k, v in json.loads(body)["headers"].items()}
        for key in ("authorization", "forwarded", "cookie"):
            self.assertNotIn(key, upstream)
        self.assertEqual(upstream.get("host"), HOST)
        self.assertEqual(upstream.get("origin"), ORIGIN)
        self.assertEqual(upstream.get("x-forwarded-host"), HOST)
        self.assertEqual(upstream.get("x-forwarded-for"), "127.0.0.1")
        self.assertEqual(upstream.get("x-session-id"), "session")

    def test_session_hooks_read_only(self):
        path = "/api/sessions/id/hooks"
        headers = {"X-Session-Id": "id"}
        for method in ("GET", "HEAD"):
            self.assertEqual(self.request(path, method=method, extra=headers)[0], 200, method)
        self.assertEqual(self.request(path, method="PUT", origin=ORIGIN, extra=headers)[0], 403)

    def test_workbench_read_only_and_approval_separate(self):
        for path in ("/api/sessions/id/workbench/current", "/api/workbench/run-id"):
            self.assertEqual(self.request(path)[0], 200, path)
        self.assertEqual(self.request("/api/workbench/run-id", method="PUT", origin=ORIGIN)[0], 403)
        for path in ("/api/evidence/id", "/api/evidence/blob/digest", "/api/evidence/session/id"):
            self.assertEqual(self.request(path)[0], 403, path)
        self.assertEqual(self.request("/api/interactions/id/decisions", method="POST", origin=ORIGIN)[0], 200)

    def test_exact_native_websocket(self):
        self.assertEqual(self.request("/ws", origin=ORIGIN, auth=False, extra=UPGRADE)[0], 401)
        for path, origin in (("/ws", None), ("/ws", "null"), ("/ws", ORIGIN + "1"),
                             ("/ws?token=fixture", ORIGIN), ("/api/sessions", ORIGIN)):
            self.assertEqual(self.request(path, origin=origin, extra=UPGRADE)[0], 403)
        self.assertEqual(self.request("/ws", origin=ORIGIN, extra=UPGRADE)[0], 101)
        self.assertEqual(self.mock.handshake.get("Origin"), ORIGIN)
        self.assertEqual(self.mock.handshake.get("Host"), HOST)
        self.assertIn("X-Forwarded-Host", self.mock.handshake)
        self.assertNotIn("Authorization", self.mock.handshake)

    def test_optional_isolated_zk_server(self):
        if not SERVER:
            self.skipTest("pass --server-bin for the isolated Rust check")
        backend = port()
        home = self.root / "server"
        home.mkdir()
        env = {
            "HOME": str(home), "TMPDIR": str(home), "ZK_PORT": str(backend),
            "ZK_HOST": "127.0.0.1", "ZK_PYTHON_ENABLED": "false", "ZK_CRON_ENABLED": "false",
            "ZK_LLM_BASE_URL": "http://127.0.0.1:1/v1", "ZK_DEV_ALLOW_DEMO_CREDENTIAL": "0",
            "ZK_DEMO_CREDENTIAL_DB": str(Path(__file__).resolve().parents[2] /
                                         "configuration/bootstrap/demo-credentials.db"),
            "MCP_REGISTRY_PATH": str(home / "mcp.json"), "ZK_WORKSPACE_DEFAULT_ROOT": str(home),
            "ZK_WORKSPACE_ALLOWED_ROOTS": str(home), "ZK_LOG": "error",
        }
        with subprocess.Popen([SERVER], cwd=home, env=env, stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
            try:
                for _ in range(100):
                    self.assertIsNone(proc.poll(), "isolated server exited")
                    try:
                        check_backend(backend)
                        break
                    except ConnectionRefusedError:
                        time.sleep(0.05)
                entry = port()
                password = secrets.token_urlsafe(24)
                auth = {"Authorization": basic(password)}
                with gateway(self.root / "dist", password, entry, backend):
                    for path in ("/api/config", "/api/models", "/api/projects", "/api/sessions"):
                        self.assertEqual(self.request(path, entry=entry, auth=False, extra=auth)[0], 200, path)
                    self.assertEqual(self.request("/ws", entry=entry, auth=False,
                                                  origin=ORIGIN, extra={**auth, **UPGRADE})[0], 101)
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    proc.kill()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-bin", type=Path, help="Also test a disposable, isolated zk-server process")
    options = parser.parse_args()
    SERVER = options.server_bin.resolve(strict=True) if options.server_bin else None
    unittest.main(argv=[sys.argv[0]], verbosity=2)
