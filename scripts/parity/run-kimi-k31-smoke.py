#!/usr/bin/env python3
"""Run Kimi K3.1 Pro Highspeed (or explicit Pro) with bounded requests.

The .env file is parsed as data, never sourced or evaluated. Only the two exact
credential names below are read. Use one key per route. Both routes together make
at most eight synthetic requests
(2048 output tokens / 90 seconds each); no external tools or private files are sent.
"""

import argparse
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys


KEY_NAMES = ("LLM_PROVIDER_MOONSHOT_API_KEY", "LLM_PROVIDER_KIMI_CODE_API_KEY")
ROUTE_KEYS = {"both": KEY_NAMES, "moonshot": KEY_NAMES[:1], "kimi-code": KEY_NAMES[1:]}
ROUTE_FILTERS = {"both": (), "moonshot": ("moonshot_k31_",), "kimi-code": ("kimi_code_k31_",)}
REPO_ROOT = Path(__file__).resolve().parents[2]


def read_credentials(path: Path, required_keys: tuple[str, ...] = KEY_NAMES) -> dict[str, str]:
    """Parse exactly one nonblank assignment for each selected allowlisted key."""
    if not required_keys or any(name not in KEY_NAMES for name in required_keys):
        raise ValueError("invalid credential allowlist")
    credentials: dict[str, str] = {}
    try:
        content = path.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeError):
        raise ValueError("cannot read the selected .env file") from None
    for line in content.splitlines():
        assignment = re.match(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$", line)
        if not assignment or assignment[1] not in required_keys:
            continue
        name, raw = assignment.groups()
        if name in credentials:
            raise ValueError(f"duplicate allowlisted key: {name}")
        try:
            values = shlex.split(raw, comments=True, posix=True)
        except ValueError:
            raise ValueError(f"invalid quoting for {name}") from None
        if len(values) != 1 or not values[0].strip():
            raise ValueError(f"missing or invalid value for {name}")
        value = values[0]
        if any(char.isspace() or ord(char) < 32 for char in value):
            raise ValueError(f"whitespace/control characters are not supported in {name}")
        if "," in value:
            raise ValueError(f"provide exactly one credential for {name}")
        credentials[name] = value
    missing = [name for name in required_keys if name not in credentials]
    if missing:
        raise ValueError("missing required credentials: " + ", ".join(missing))
    return credentials


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--env-file", type=Path,
        default=Path(os.environ.get("ZK_REFERENCE_ENV", str(REPO_ROOT / ".env"))),
        help="credential file (default: ZK_REFERENCE_ENV or repository .env)",
    )
    parser.add_argument(
        "--route", choices=ROUTE_KEYS, default="both",
        help="routes to test; only selected route credentials are required (default: both)",
    )
    parser.add_argument(
        "--variant", choices=("highspeed", "pro"), default="highspeed",
        help="use the current Highspeed IDs or explicitly test the earlier Pro IDs",
    )
    args = parser.parse_args()
    try:
        credentials = read_credentials(args.env_file, ROUTE_KEYS[args.route])
    except ValueError as error:
        print(f"Kimi K3.1 Pro smoke failed: {error}", file=sys.stderr)
        return 2
    environment = os.environ.copy()
    for key in KEY_NAMES:
        environment.pop(key, None)
    environment.update(credentials)
    environment["ZK_KIMI_K31_VARIANT"] = args.variant
    print(
        f"Kimi K3.1 Pro: variant={args.variant}, route={args.route}, streaming + tool round trip + "
        "synthetic vision; 90s/2048 tokens per request", flush=True,
    )
    try:
        result = subprocess.run(
            ["cargo", "test", "-p", "zk-llm", "--test", "kimi_k31_live", *ROUTE_FILTERS[args.route], "--",
             "--ignored", "--nocapture", "--test-threads=1"],
            cwd=REPO_ROOT, env=environment, check=False,
        )
    except OSError:
        print("Kimi K3.1 Pro smoke failed: could not start cargo", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130
    if result.returncode:
        print(
            f"Kimi K3.1 Pro smoke failed: route={args.route}, cargo exit={result.returncode}; see test diagnostics above",
            file=sys.stderr,
        )
    return result.returncode


if __name__ == "__main__":
    sys.exit(main())
