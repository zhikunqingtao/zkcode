"""Static Rust declarations, resolvable calls and literal Axum route bindings.

Work on ASTs only. No build scripts, macro expansion, trait dispatch, dynamic
paths or inferred receiver types. A match is advisory, never runtime evidence.
"""

from collections import defaultdict
from dataclasses import dataclass
import logging
from pathlib import Path
from typing import Iterable, Iterator

from services.tree_sitter_service import TreeSitterService


logger = logging.getLogger(__name__)
Name = tuple[str, ...]
_HTTP = {"get", "put", "post", "delete", "head", "options", "patch", "trace"}
_TEST_ATTRIBUTES = {"#[cfg(test)]", "#[test]", "#[tokio::test]", "#[async_std::test]"}


def _text(node) -> str:
    return node.text.decode("utf-8")


def _module(path: Path, root: Path) -> Name:
    # Distinct workspace crates must never share a 'crate::' namespace.
    parts = path.relative_to(root).with_suffix("").parts
    src = max((i + 1 for i, part in enumerate(parts[:-1]) if part == "src"), default=0)
    namespace = "/".join(parts[:src]) or "crate"
    end = -1 if parts[-1] in ("lib", "main", "mod") else len(parts)
    return (namespace, *parts[src:end])


def _imports(node, prefix: Name = ()) -> Iterator[tuple[str, Name]]:
    if node is None:
        return
    if node.type == "scoped_use_list":
        path = node.child_by_field_name("path")
        parts = tuple(_text(path).split("::")) if path else ()
        yield from _imports(node.child_by_field_name("list"), prefix + parts)
    elif node.type == "use_list":
        for child in node.named_children:
            yield from _imports(child, prefix)
    elif node.type == "use_as_clause":
        alias = node.child_by_field_name("alias")
        path = node.child_by_field_name("path")
        if alias and path:
            yield _text(alias), prefix + tuple(_text(path).split("::"))
    elif node.type == "self" and prefix:
        yield prefix[-1], prefix
    elif node.type in {"identifier", "scoped_identifier"}:
        path = prefix + tuple(_text(node).split("::"))
        yield path[-1], path


def _items(body, skip_tests: bool):
    omit = False
    for child in body.named_children:
        if child.type == "attribute_item":
            omit |= skip_tests and "".join(_text(child).split()) in _TEST_ATTRIBUTES
        elif child.type not in {"line_comment", "block_comment"}:
            if not omit:
                yield child
            omit = False


@dataclass
class Function:
    module: Name
    owner: str | None
    name: str
    imports: dict[str, Name]

    @property
    def key(self) -> Name:
        return (*self.module, self.owner, self.name) if self.owner else (*self.module, self.name)

    def resolve(self, path: Name) -> Name | None:
        if path[0] == "Self":
            return (*self.module, self.owner, *path[1:]) if self.owner else None
        module = self.module
        if path[0] in self.imports:
            path = self.imports[path[0]] + path[1:]
            if path[0] not in {"super", "self"}:
                module = module[:1]
        if path[0] == "crate":
            return (module[0], *path[1:])
        if path[0] == "self":
            path = path[1:]
        while path and path[0] == "super":
            if len(module) == 1:
                return None
            module, path = module[:-1], path[1:]
        return module + path


def _functions(body, module: Name, skip_tests: bool, owner=None, inherited=None):
    items = list(_items(body, skip_tests))
    uses = dict(inherited or {})
    for item in items:
        if item.type == "use_declaration":
            uses.update(_imports(item.child_by_field_name("argument")))
    for item in items:
        nested = item.child_by_field_name("body")
        if nested is None:
            continue
        name = TreeSitterService.declaration_name(item)
        if not name:
            continue
        if item.type == "mod_item":
            yield from _functions(nested, (*module, name), skip_tests)
        elif item.type in {"impl_item", "trait_item"}:
            yield from _functions(nested, module, skip_tests, name, uses)
        elif item.type == "function_item":
            yield Function(module, owner, name, uses), item


def _signature(node) -> dict:
    """Collect only the declared pattern and type. Axum uses destructuring extractors."""
    params = node.child_by_field_name("parameters")
    returns = node.child_by_field_name("return_type")
    arguments = []
    for arg in params.named_children if params else ():
        pattern = arg.child_by_field_name("pattern")
        declared = arg.child_by_field_name("type")
        if pattern and declared:
            arguments.append({"name": _text(pattern), "type": _text(declared)})
    return {"parameters": arguments, "return_type": _text(returns) if returns else "()"}


def _route_bindings(call, fn: Function):
    arguments = call.child_by_field_name("arguments")
    if not arguments or len(arguments.named_children) != 2:
        return
    literal, chain = arguments.named_children
    if literal.type != "string_literal" or literal.has_error:
        return
    route = _text(literal)[1:-1]
    if not route.startswith("/") or "\\" in route:
        return
    # .route("/x", get(api::read).post(api::write).layer(...))
    bindings = []
    while chain and chain.type == "call_expression":
        callee = chain.child_by_field_name("function")
        args = chain.child_by_field_name("arguments")
        if not callee or not args:
            return
        if callee.type == "field_expression":
            method = _text(callee.child_by_field_name("field"))
            chain = callee.child_by_field_name("value")
        else:
            path = tuple(_text(callee).split("::"))
            resolved = fn.imports.get(path[0], path[:1]) + path[1:]
            if resolved[:-1] != ("axum", "routing") or resolved[-1] not in _HTTP:
                return
            method, chain = resolved[-1], None
        if method in _HTTP and len(args.named_children) == 1:
            handler = args.named_children[0]
            if handler.type in {"identifier", "scoped_identifier"}:
                key = fn.resolve(tuple(_text(handler).split("::")))
                if key:
                    bindings.append((key, method.upper(), route))
    if chain is None:
        yield from reversed(bindings)


def _calls(body, fn: Function):
    stack = [body]
    while stack:
        node = stack.pop()
        if node.type == "function_item":
            continue
        stack.extend(reversed(node.named_children))
        if node.type != "call_expression":
            continue
        callee = node.child_by_field_name("function")
        if callee and callee.type == "generic_function":
            callee = callee.child_by_field_name("function")
        if not callee or callee.has_error:
            continue
        if callee.type in {"identifier", "scoped_identifier"}:
            yield fn.resolve(tuple(_text(callee).split("::"))), None, None
        elif callee.type == "field_expression":
            field = _text(callee.child_by_field_name("field"))
            value = callee.child_by_field_name("value")
            if value and value.type == "self":
                yield fn.resolve(("Self", field)), None, None
            if field == "route":
                yield from _route_bindings(node, fn)


def build_rust_graph(builder, root: Path, paths: Iterable[Path], skip_tests: bool):
    """Index all declarations first, then resolve only unambiguous references."""
    from .call_graph_builder import CallGraphNode

    parser = TreeSitterService()
    if not parser.is_available():
        return
    index = defaultdict(list)
    pending = []
    for path in paths:
        try:
            tree = parser.parse(path.read_text(encoding="utf-8"), "rust")
        except (OSError, UnicodeError, ValueError) as error:
            logger.warning("Unable to parse Rust file %s: %s", path, type(error).__name__)
            continue
        for fn, node in _functions(tree, _module(path, root), skip_tests):
            first = node.start_point[0] + 1
            node_id = ".".join(("rust", *fn.key))
            if index[fn.key]:
                node_id += f"@{path.name}:{first}"
            index[fn.key].append(node_id)
            builder._add_node(CallGraphNode(
                id=node_id, name=fn.name, type="function", file_path=str(path),
                line_range=(first, node.end_point[0] + 1),
                language="rust", confidence="medium",
            ))
            builder.graph.nodes[node_id].update(owner=fn.owner or fn.module[-1], **_signature(node))
            body = node.child_by_field_name("body")
            for key, method, route in _calls(body, fn):
                if key:
                    pending.append((node_id, key, method, route))

    for caller, target, method, route in pending:
        matches = index.get(target, [])
        if len(matches) != 1:
            continue
        target_id = matches[0]
        if method is None:
            builder._add_edge(caller, target_id)
        else:
            attrs = builder.graph.nodes[target_id]
            attrs["type"] = "api"
            builder._nodes[target_id].type = "api"
            binding = {"http_method": method, "path": route}
            routes = attrs.setdefault("routes", [])
            if binding not in routes:
                routes.append(binding)
