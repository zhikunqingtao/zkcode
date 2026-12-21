#!/usr/bin/env python3
"""Inventory the full upstream tree and its reviewed local additions.

python3 scripts/migration/audit-current-tree.py --source ../zhikuncode --check
Add --paths to print group, path and blob id as JSON lines for independent review.
No checkout, commits, source writes, provider requests or Git content filters.
"""
import argparse
import collections
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "docs/migration/2026-12-source-inventory.json"
MAIN = "backend/src/main/java/com/aicodeassistant/"
TEST = "backend/src/test/java/com/aicodeassistant/"
RES = "backend/src/main/resources/"
# Only reviewed program inputs can enter the worktree digest. In particular,
# unknown/untracked user material is never read just because Git noticed it.
ALLOWED = {
    MAIN + suffix + ".java" for suffix in (
        "engine/QueryEngine", "model/Usage", "run/RunControlService", "run/RunTracker",
        "service/SessionRepository", "config/database/V028_AddRunCostAttribution",
        "controller/UsageController", "run/UsageSummaryRepository",
    )
} | {
    TEST + suffix + ".java" for suffix in (
        "run/RunControlServiceUsageSnapshotTest", "config/database/V028AddRunCostAttributionTest",
        "controller/UsageSummaryControllerTest", "model/UsageTest",
        "run/RunControlServiceSessionUsageTest", "run/UsageSummaryRepositoryTest",
    )
} | {RES + "model-prices.md"}
PRIVATE = {"frontend/decision-model.png", "frontend/decision-model.txt"}

# These are review entry points, never inferred implementation verdicts.
JAVA = {
    "agent": "engine/agent/mod", "artifact": "server/api/artifact",
    "asr": "server/api/speech", "authorization": "authz/gateway",
    "bridge": "server/api/remote", "command": "server/command/mod",
    "config": "server/config", "context": "engine/context/mod", "controller": "server/routes",
    "coordinator": "engine/coordinator/service", "engine": "engine/engine",
    "exception": "server/error", "history": "engine/file_history", "hook": "engine/hook/mod",
    "interaction": "server/interaction/mod", "keybinding": "server/api/editor_preferences",
    "llm": "llm/registry", "lsp": "tools/lsp/mod", "mcp": "mcp/manager",
    "memdir": "engine/memdir", "model": "protocol/model", "notify": "protocol/server_message",
    "observability": "engine/observability", "permission": "authz/service",
    "persistence": "db/lib", "plugin": "engine/plugin/mod", "prompt": "engine/prompt/mod",
    "python": "server/python/mod", "run": "db/run", "sandbox": "authz/path_security",
    "security": "server/middleware", "service": "engine/conversation_service",
    "session": "db/session", "skill": "server/skill/mod", "sse": "server/api/query_stream",
    "state": "db/task_runtime", "support": "protocol/envelope", "tool": "tools/executor",
    "tts": "server/api/speech", "util": "server/api/file", "verify": "server/api/verify",
    "websocket": "server/ws/hub", "workbench": "server/api/workbench",
    "Application.java": "server/main", "AiCodingTestSuite.java": "server/lib",
}
TOOLS = {
    "agent": "agent_tool", "artifact": "evidence", "bash": "bash", "config": "config_tool",
    "impl": "builtin", "interaction": "ask_user_question", "notebook": "notebook",
    "process": "process", "recovery": "run_scope", "repl": "repl/mod",
    "search": "tool_search/mod", "task": "task_tools", "verify": "verify_journey/mod",
}
JAVA_TESTS = {
    "agent": "production_runtime_roundtrip", "artifact": "artifact_api", "command": "command_api",
    "controller": "rest_api", "history": "file_snapshot", "hook": "hooks_api",
    "interaction": "interaction_lifecycle", "mcp": "mcp_api", "memdir": "memory_history_api",
    "python": "python_sidecar", "run": "run_termination", "session": "session_snapshot_api",
    "skill": "skill_api", "sse": "query_stream", "tool": "tool_api", "verify": "verify_api",
    "websocket": "ws_channel", "workbench": "workbench_api",
}
# Route concrete execution paths ahead of broad package-level entry points.
BEHAVIOR = {
    "workbench/AcceptanceCriteriaExtractor.java": ("criteria", "engine/acceptance_criteria"),
    "workbench/StructuredSummaryExtractor.java": ("summary", "server/api/workbench/summary"),
    "workbench/WorkbenchTaskService.java": ("task-overview", "db/workbench"),
    "workbench/WorkbenchRunLinkService.java": ("task-overview", "db/workbench"),
    "notify/NotificationService.java": ("journey-alerts", "db/evidence"),
    "coordinator/SwarmController.java": ("swarm-api", "server/api/swarm"),
    "coordinator/SwarmWorkerRunner.java": ("swarm-runtime", "server/team_runtime"),
    "coordinator/SwarmService.java": ("swarm-runtime", "server/team_runtime"),
    "service/AnomalyEventRepository.java": ("anomaly-storage", "db/anomaly"),
    "command/impl/DoctorCommand.java": ("doctor", "server/command/builtin/doctor"),
    "lsp/ChangeImpactAnalyzer.java": ("impact", "tools/lsp/impact"),
    "tool/impl/LspTool.java": ("language-tool", "tools/lsp/mod"),
    "tool/impl/GlobTool.java": ("glob", "tools/glob"),
    "tool/impl/WebFetchTool.java": ("web-fetch", "tools/web_fetch"),
    "tool/impl/VerifyPlanExecutionTool.java": ("verify-plan", "tools/verify_plan"),
    "skill/SkillRegistry.java": ("skill-registry", "server/skill/registry"),
    "skill/SkillExecutor.java": ("skill-dispatch", "server/ws/inbound"),
    "mcp/McpToolAdapter.java": ("mcp-tool", "mcp/tool_adapter"),
    "mcp/McpAuthTool.java": ("mcp-authorization", "mcp/oauth/mod"),
    "mcp/McpStdioTransport.java": ("mcp-stdio", "mcp/stdio"),
    "mcp/schema/SchemaCompressor.java": ("mcp-schema", "mcp/schema"),
    "mcp/schema/SchemaCompressorTest.java": ("mcp-schema", "mcp/schema"),
    "controller/McpServiceController.java": ("mcp-service", "server/api/mcp"),
}
REASONS = {
    "private": "只列本地状态，不读取或散列决策材料。",
    "publish": "Meoo/OSS 专属发布、配套测试与发布技能不进入本机发布链。",
    "deployment": "JVM/容器部署依赖不照搬，当前使用本机启动与独立 Python 服务。",
    "legacy": "旧示例项目、测试暂存和备份不纳入产品源码。",
    "evidence": "旧产品的报告、测评、媒体与采集脚本不能充当当前版本验证结果。",
    "windows": "当前 macOS 目标不移植 Windows 专属执行器。",
    "bridge": "单独审查旧设备配对协议，当前远程控制接口只作边界参照。",
    "workbench": "在开发工作台核对任务与交付能力，不恢复旧模式开关。",
    "env": "配置和测试样本仅使用 Git 树元数据，不读取工作区环境文件。",
}


def rust(short):
    crate, module = short.split("/", 1)
    return f"crates/zk-{crate}/src/{module}.rs"


def classify(path):
    """Return topic, zkcode reference file/directory and optional scope note."""
    if path.startswith((MAIN, TEST)):
        root, topic = (MAIN, "java") if path.startswith(MAIN) else (TEST, "java-tests")
        sub = path[len(root):].split("/")
        pkg, name = sub[0], sub[-1]
        if entry := BEHAVIOR.get(path[len(root):]):
            label, module = entry
            return topic + "/" + label, rust(module), ""
        if sub[:2] == ["mcp", "server"]:
            return topic + "/reverse-mcp", rust("server/api/mcp_server"), ""
        if "Meoo" in name or name.startswith(("Oss", "PublishOss", "PublishArtifact")) or "meoo" in sub:
            return topic + "/publication", "", "publish"
        if "Usage" in name or "RunCostAttribution" in name:
            return topic + "/usage", ("crates/zk-server/tests/usage_api.rs" if root == TEST else rust("db/usage")), ""
        if "SessionMerge" in name or pkg == "session" and "merge" in sub:
            return topic + "/merge", rust("db/session_merge"), ""
        if "SessionSnapshot" in name:
            return topic + "/snapshot", rust("engine/session_snapshot"), ""
        if "BrowserReplay" in name:
            return topic + "/replay", rust("server/api/browser_replay"), ""
        if pkg == "tool" and len(sub) > 2:
            if sub[1] == "powershell":
                return topic + "/tool/windows", "", "windows"
            if sub[1] in TOOLS:
                return topic + "/tool/" + sub[1], rust("tools/" + TOOLS[sub[1]]), ""
        if pkg not in JAVA:
            return topic + "/other", "", "unknown"
        if pkg == "config" and "database" in sub:
            return topic + "/database", rust("db/lib"), ""
        if root == TEST and pkg in JAVA_TESTS:
            return topic + "/" + pkg, "crates/zk-server/tests/" + JAVA_TESTS[pkg] + ".rs", ""
        return topic + "/" + pkg, rust(JAVA[pkg]), "bridge" if pkg == "bridge" else ""
    if path.startswith(RES):
        item = path[len(RES):]
        if item.startswith("skills/bundled/publish-"):
            return "skills/publication", "", "publish"
        if item.startswith("skills/"):
            return "skills/bundled", "crates/zk-server/resources/skills/bundled", ""
        if item.startswith("prompts/"):
            return "resources/prompts", rust("engine/system_prompt"), ""
        if item.startswith("static/"):
            return "resources/static", "crates/zk-server/resources/static", ""
        if item == "model-prices.md":
            return "resources/prices", "crates/zk-engine/src/llm_ledger/model-prices.md", ""
        return "resources/config", rust("server/config"), ""
    if path.startswith("backend/src/test/resources/"):
        if "/meoo/" in path:
            return "fixtures/publication", "", "publish"
        if path.endswith(".env"):
            return "fixtures/environment", "", "env"
        if "browser-replay" in path:
            return "fixtures/browser", "crates/zk-server/tests/browser_replay_api.rs", ""
        if "memory-search" in path:
            return "fixtures/memory", "crates/zk-server/tests/memory_history_api.rs", ""
        return "fixtures/backend", "crates/zk-server/tests", ""
    if path.startswith(("workspace/", "backend/workspace/", "backend/src/routes/", "backend/src/index.ts", "backend/src/types.ts")):
        return "workspace/examples", "", "legacy"
    if path.startswith("backend/"):
        return "backend/build", "Cargo.toml", "deployment"
    if path.startswith("frontend/src/"):
        parts = path.split("/")
        if parts[2:4] == ["components", "workbench"] or "/useSimpleWorkbenchData." in path:
            return "ui/workbench", "frontend/src/components/session/SessionOutcome.tsx", "workbench"
        depth = 4 if parts[2] == "components" else 3
        if len(parts) == depth:
            depth -= 1
        return "ui/" + ("/".join(parts[2:depth]) or "app"), "/".join(parts[:depth]), ""
    if path.startswith(("frontend/tests/", "frontend/e2e/")):
        if path.endswith("simple-workbench.spec.ts"):
            return "ui/workbench-tests", "frontend/e2e/developer-workbench.spec.ts", "workbench"
        if any(fragment in path for fragment in ("apos", "code-diagram", "code-path")):
            return "ui/analysis-tests", "frontend/e2e/analysis-backend.spec.ts", ""
        if "theme-" in path or "jelly-" in path:
            return "ui/theme-tests", "frontend/e2e/theme-effects.spec.ts", ""
        return "ui/" + path.split("/")[1], "frontend/e2e/production-backend.spec.ts", ""
    if path.startswith("frontend/"):
        if "/.env" in path:
            return "ui/environment", "", "env"
        return "ui/build", "frontend/package.json", ""
    if path.startswith("python-service/"):
        parts = path.split("/")
        depth = 3 if parts[1] == "src" and len(parts) > 3 else 2
        if len(parts) == 2:
            return "python/build", "python-service/pyproject.toml", ""
        if "/fixtures/" in path:
            return "fixtures/python", "python-service/tests", ""
        return "python/" + "/".join(parts[1:depth]), "/".join(parts[:depth]), ""
    if path.startswith("tools/office-regression/"):
        kind = path.split("/")[2]
        if kind in ("fixtures", "tests", "scripts"):
            return "office/" + kind, "tools/office-regression/" + kind, ""
        return "office/runner", "tools/office-regression/native_runner.py", ""
    if path.startswith("docs/"):
        kind = path.split("/")[1]
        if path.startswith("docs/swe-bench/scripts/"):
            if path.rsplit("/", 1)[-1] in {"swe_bench.py", "verify_submission.py", "merge-final.py", "gen_results.py"}:
                return "docs/benchmark-adapter", "scripts/testing/swe_bench.py", ""
            return "docs/benchmark-scripts", "", "evidence"
        if kind in ("swe-bench", "case-studies", "test-results", "assets"):
            return "docs/" + kind, "", "evidence"
        if kind == "deployment":
            return "docs/deployment", "docs/dev-run.md", "deployment"
        if kind == "mobile-access.md":
            return "docs/mobile", "docs/mobile-access.md", ""
        if "session-merge" in kind:
            return "docs/merge", rust("db/session_merge"), ""
        return "docs/guides", "docs/architecture.md", ""
    if path.startswith("scripts/"):
        if path == "scripts/verify_all_preds.py":
            return "scripts/benchmark-check", "scripts/testing/swe_bench.py", ""
        if "docker-" in path:
            return "scripts/container", "", "deployment"
        if any(word in path for word in ("king-", "gold-", "all_preds")):
            return "scripts/evidence", "", "evidence"
        if path.startswith("scripts/meoo/"):
            return "scripts/publication", "", "publish"
        if path.startswith("scripts/mobile-access/"):
            return "scripts/mobile", "scripts/mobile-access/start.py", ""
        if path.startswith("scripts/mcp/"):
            return "scripts/mcp", rust("mcp/profiles"), ""
        return "scripts/checks", "scripts/parity/run-local-gates.sh", ""
    if path.startswith(".zhikun/skills/"):
        return "skills/project", ".zkcode/skills", ""
    if path.startswith("configuration/mcp/"):
        return "configuration/mcp", "configuration/mcp/mcp_capability_registry.json", ""
    if path.startswith(".github/"):
        return "repo/automation", ".github/workflows/ci.yml", ""
    if path in ("Dockerfile", "docker-entrypoint.sh", "docker-compose.yml", ".dockerignore"):
        return "deployment/docker", "scripts/setup-macos.sh", "deployment"
    if path in ("start.sh", "stop.sh"):
        return "deployment/local", "start.sh", ""
    if path.startswith(".env"):
        return "configuration/template", "docs/configuration.md", "env"
    if "/" not in path:
        return "repo/root", "README.md", ""
    return "other", "", "unknown"


def git(source, *args):
    return subprocess.check_output([
        "git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-C", str(source), *args
    ])


def status(source):
    raw = git(source, "status", "--porcelain=v1", "-z", "--no-renames", "--untracked-files=all",
              "--", ".", ":(exclude,glob)**/.env*", ":(exclude,glob)**/*.env")
    return {r[3:].decode(): r[:2].decode() for r in raw.split(b"\0") if r}


def local_blob(source, path, algorithm):
    target = source / path
    if target.resolve() != target:
        raise ValueError(f"symlink in reviewed source: {path}")
    with target.open("rb") as handle:
        before = os.fstat(handle.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_size > 16 * 1024 * 1024:
            raise ValueError(f"not an ordinary source file: {path}")
        data = handle.read()
        after = target.stat()
        if (before.st_ino, before.st_mtime_ns, before.st_size) != (after.st_ino, after.st_mtime_ns, len(data)):
            raise ValueError(f"file changed during read: {path}")
    digest = hashlib.new(algorithm, f"blob {len(data)}\0".encode() + data).hexdigest()
    return ("100755" if before.st_mode & stat.S_IXUSR else "100644", digest)


def signature(rows):
    h = hashlib.sha256()
    for name, (mode, oid) in sorted(rows.items()):
        h.update(f"{name}\0{mode}\0{oid}\n".encode())
    return h.hexdigest()


def inventory(source, paths):
    if Path(git(source, "rev-parse", "--show-toplevel").decode().strip()).resolve() != source:
        raise ValueError("--source must be the repository root")
    commit = git(source, "rev-parse", "HEAD").decode().strip()
    algorithm = git(source, "rev-parse", "--show-object-format").decode().strip()
    head = {}
    for entry in git(source, "ls-tree", "-r", "-z", commit).split(b"\0"):
        if entry:
            meta, name = entry.split(b"\t", 1)
            mode, kind, oid = meta.decode().split()
            if kind != "blob":
                raise ValueError("unexpected non-blob entry")
            head[name.decode()] = (mode, oid)
    if not any(path.startswith(MAIN) for path in head):
        raise ValueError("--source does not contain the zhikuncode Java tree")
    changes = status(source)
    work = head.copy()
    local = []
    for name, code in sorted(changes.items()):
        if name in PRIVATE:
            if code != "??":
                raise ValueError("review decision material status separately")
            local.append([code, name, "private"])
            continue
        if name not in ALLOWED or code not in (" M", "??", "M ", "A ", "MM", "AM"):
            raise ValueError("unreviewed local source change; review before extending ALLOWED")
        work[name] = local_blob(source, name, algorithm)
        local.append([code, name, work[name][1]])
    # Four deliberately reviewed skill files are ignored in the source repo.
    # Keep their provenance separate from HEAD, ordinary status and overlay totals.
    supplemental = []
    for skill in ("browser-e2e-test", "full-page-screenshot", "subagent-driven-development", "translate"):
        name = f".zhikun/skills/{skill}.md"
        target = f".zkcode/skills/{skill}.md"
        if name not in work and (source / name).exists():
            if not (ROOT / target).is_file():
                raise ValueError(f"missing skill: {target}")
            supplemental.append([name, local_blob(source, name, algorithm)[1], target])
    groups = collections.defaultdict(dict)
    totals = collections.Counter()
    for name, meta in sorted(work.items()):
        category, target, reason = classify(name)
        if reason == "unknown":
            raise ValueError(f"unclassified source: {name}")
        if target and not (ROOT / target).exists():
            raise ValueError(f"missing review entry: {target}")
        groups[(category, target, reason)][name] = meta
        totals[category.split("/")[0]] += 1
        if paths:
            print(json.dumps([category, name, *meta], ensure_ascii=False))
    if sum(totals.values()) != len(work) or len({key[0] for key in groups}) != len(groups):
        raise ValueError("group coverage or identity mismatch")
    if changes != status(source) or commit != git(source, "rev-parse", "HEAD").decode().strip():
        raise ValueError("source changed during audit")
    return {
        "schema": 1,
        "scope": "完整 HEAD 路径清点与已审查的本地覆盖。入口仅用于定位复查，分类、文件存在和摘要均不证明功能等价、测试通过或已完成迁移。",
        "digest": "SHA256 over UTF-8 bytewise sorted path + NUL + git mode + NUL + lowercase blob id + LF per file. Local ids use raw Git blob framing without filters.",
        "source": {"commit": commit, "objectFormat": algorithm, "headCount": len(head),
                   "headSha256": signature(head)},
        "localScope": "Git porcelain v1 -z，排除忽略项、.env* 与 *.env。只读白名单源码；decision-model 仅列状态，不纳入覆盖树。逐项采样，非原子快照。",
        "changes": len(changes),
        "localColumns": ["XY", "path", "blobOrPrivate"],
        "local": local,
        "additionalColumns": ["ignoredSkillOutsideTotals", "sourceBlob", "adaptedEntry"],
        "additional": supplemental,
        "count": len(work), "sha256": signature(work),
        "totals": dict(sorted(totals.items())),
        "topLevel": dict(sorted(collections.Counter(
            name.split("/", 1)[0] if "/" in name else "(root)" for name in work
        ).items())),
        "notes": REASONS,
        "groupColumns": ["topic", "count", "sha256", "reviewEntry", "scopeNote"],
        "groups": [[key, len(rows), signature(rows), target, note]
                   for (key, target, note), rows in sorted(groups.items())],
    }


def serialize(report):
    # One physical line per group for compact, diff-friendly reviews.
    def encode(value):
        return json.dumps(value, ensure_ascii=False, separators=(",", ": "))

    lines = []
    for key, value in report.items():
        encoded = encode(value)
        if key in ("groups", "local", "additional"):
            encoded = "[\n" + ",\n".join("    " + encode(row) for row in value) + "\n  ]"
        lines.append("  " + encode(key) + ": " + encoded)
    return "{\n" + ",\n".join(lines) + "\n}\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--check", action="store_true", help="compare inventory without writing")
    parser.add_argument("--paths", action="store_true", help="print full group membership without writing")
    args = parser.parse_args()
    report = inventory(args.source.resolve(strict=True), args.paths)
    content = serialize(report).encode()
    if args.check:
        if not OUTPUT.is_file() or OUTPUT.read_bytes() != content:
            sys.exit("inventory mismatch; review changed source or target entries")
    elif not args.paths:
        OUTPUT.write_bytes(content)
    print(f"HEAD {report['source']['headCount']}, changes {report['changes']}, "
          f"review scope {report['count']}, groups {len(report['groups'])}", file=sys.stderr)


if __name__ == "__main__":
    try:
        main()
    except BrokenPipeError:
        # A caller may only need the first few entries of --paths.
        with open(os.devnull, "w") as sink:
            os.dup2(sink.fileno(), sys.stdout.fileno())
        sys.exit(1)
