"""Compare explicit HTTP method / template bindings, then inspect handlers for real behavior.

This covers Spring controller annotations and the central Axum router. It cannot
infer dynamic registrations, implicit HEAD/OPTIONS, payloads, or authorization.
Run from the zkcode checkout with --source ../zhikuncode.
"""
import argparse
from collections import defaultdict
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[2]
JAVA = Path("backend/src/main/java/com/aicodeassistant")
ROUTES = Path("crates/zk-server/src/routes.rs")
MAPPING = re.compile(
    r"^\s*@(Get|Put|Patch|Post|Delete|Request)Mapping\b(?:\s*\(([^)]*)\))?", re.M
)
ROUTE = re.compile(r'\.route\(\s*"([^"]+)"\s*,')
VERBS = re.compile(r"\b(get|put|post|patch|delete)\(")


def template(path):
    return re.sub(r"\{[^}]+\}", "{}", path)


def spring(source):
    endpoints = defaultdict(list)
    for file in sorted((source / JAVA).rglob("*.java")):
        base = ""
        for mapping in MAPPING.finditer(file.read_text(encoding="utf-8")):
            verb, args = mapping.groups()
            path_arg = re.split(r"\b(?:consumes|produces)\s*=", args or "")[0]
            paths = re.findall(r'"([^"]*)"', path_arg) or [""]
            if verb == "Request":
                base, = paths
                continue
            for path in paths:
                endpoints[(verb.upper(), template(base + path))].append(file.stem)
    return endpoints


def axum(root):
    text = re.sub(r"//[^\n]*", "", (root / ROUTES).read_text(encoding="utf-8"))
    entries = list(ROUTE.finditer(text))
    result = set()
    for route in entries:
        # Only count method bindings inside this .route(...), excluding later routes.
        depth = 1
        end = route.end()
        while depth and end < len(text):
            depth += (text[end] == "(") - (text[end] == ")")
            end += 1
        verbs = VERBS.findall(text, route.end(), end)
        if depth or not verbs:
            raise ValueError(f"Check Axum registration manually: {route.group(1)}")
        result.update((verb.upper(), template(route.group(1))) for verb in verbs)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--all", action="store_true", help="also print matching bindings")
    args = parser.parse_args()
    old, new = spring(args.source), axum(ROOT)
    if not old or not new:
        parser.error("Check source and target layout")
    print(f"Spring {len(old)}, Axum {len(new)}, common {len(new & old.keys())}")
    for key in sorted(old):
        if args.all or key not in new:
            print("matched" if key in new else "inspect", *key, ",".join(old[key]))


if __name__ == "__main__":
    main()
