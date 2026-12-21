#!/usr/bin/env python3
"""Optional zkcode gateway. Does not start a backend, frontend build or tunnel."""

import argparse
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException
import json
from pathlib import Path
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
DIST = HERE.parents[1] / "frontend" / "dist"
HOST = "127.0.0.1:5273"  # Phone-side socket. Already trusted by zk-server.
ENTRY = 15173
BACKEND = 8082


def check_backend(port):
    """Fail closed on a different app, an unreachable server or another auth mode."""
    connection = HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        connection.request("GET", "/api/auth/status")
        response = connection.getresponse()
        data = json.loads(response.read(4096))
        if (response.status != 200 or not isinstance(data, dict)
                or data.get("authMode") != "localhost" or data.get("authenticated") is not True):
            raise RuntimeError("需要使用默认 localhost 模式的 zk-server。")
    finally:
        connection.close()


def configuration(caddy, env, password, entry, backend):
    if (entry == backend or 5273 in (entry, backend)
            or not all(type(p) is int and 1024 <= p <= 65535 for p in (entry, backend))):
        raise RuntimeError("网关端口与服务端口必须相互独立。")
    # Never put a password in argv, shell history, environment, files or logs.
    result = subprocess.run(
        [caddy, "hash-password", "--algorithm", "argon2id"],
        input=password + "\n", capture_output=True, text=True, timeout=10, env=env,
    )
    hashed = result.stdout.strip()
    if result.returncode or not re.fullmatch(r"\$argon2id\$[A-Za-z0-9/+$,=]+", hashed):
        raise RuntimeError("Caddy 无法生成 Argon2id 哈希，请检查安装版本。")
    return (HERE.joinpath("mobile-access.Caddyfile").read_text()
            .replace("__ENTRY_PORT__", str(entry))
            .replace("__BACKEND_PORT__", str(backend))
            .replace("__HASH__", hashed))


@contextmanager
def gateway(dist, password, entry=ENTRY, backend=BACKEND):
    caddy = shutil.which("caddy")
    if not caddy:
        raise RuntimeError("找不到 Caddy。")
    if (not (dist / "index.html").is_file() or not (dist / "assets").is_dir()
            or dist.is_symlink() or any(file.is_symlink() for file in dist.rglob("*"))):
        raise RuntimeError("需要不含符号链接的 frontend/dist 生产构建。")
    check_backend(backend)
    with tempfile.TemporaryDirectory(prefix="zk-mobile-") as home:
        env = {"HOME": home, "TMPDIR": home}
        config = configuration(caddy, env, password, entry, backend)
        proc = subprocess.Popen(
            [caddy, "run", "--adapter", "caddyfile", "--config", "-"],
            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            cwd=dist, env=env, text=True,
        )
        try:
            with proc.stdin:
                proc.stdin.write(config)
            for _ in range(100):
                if proc.poll() is not None:
                    raise RuntimeError("网关未启动，请检查 Caddy 版本和端口占用。")
                conn = HTTPConnection("127.0.0.1", entry, timeout=1)
                try:
                    conn.request("GET", "/", headers={"Host": HOST})
                    result = conn.getresponse()
                    if result.status != 401 or "zkcode-mobile" not in result.getheader("WWW-Authenticate", ""):
                        raise RuntimeError("网关匿名拒绝检查失败。")
                    break
                except ConnectionRefusedError:
                    time.sleep(0.05)
                finally:
                    conn.close()
            else:
                raise RuntimeError("网关启动超时。")
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def stop(_signal, _frame):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", action="store_true", help="启动本机回环网关，需要独立加密转发")
    if not parser.parse_args().serve:
        parser.print_help()
        return
    if not sys.stdout.isatty() or not sys.stdin.isatty():
        raise SystemExit("仅支持在私人交互式终端启动，凭据不能重定向。")
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGHUP, stop)
    password = secrets.token_urlsafe(24)
    try:
        with gateway(DIST, password) as proc:
            print(f"仅监听 127.0.0.1:{ENTRY}。请自行建立加密端口转发，参阅 docs/mobile-access.md。")
            print(f"手机端打开 http://{HOST}/ ，用户名 mobile，本次密码 {password}")
            print("勿分享终端内容。按 Ctrl+C 停止网关。")
            if proc.wait():
                raise RuntimeError("网关已异常退出。")
    except KeyboardInterrupt:
        pass
    except (OSError, RuntimeError, HTTPException, ValueError, subprocess.TimeoutExpired) as error:
        raise SystemExit(str(error) if isinstance(error, RuntimeError) else
                         "启动失败，请检查本机 zk-server、前端构建及 Caddy。") from None


if __name__ == "__main__":
    main()
