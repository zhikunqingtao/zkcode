"""Production parsers and scoped worker paths for native Rust projects."""

from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from analyzers.call_graph_builder import CallGraphBuilder
from analyzers.code_path_tracer import CodePathTracer
from analyzers.flow_chart_generator import FlowChartGenerator
from analyzers.sequence_diagram_generator import SequenceDiagramGenerator
from routers import analysis, code_intel, code_quality


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    monkeypatch.setenv("WORKSPACE_ROOT", str(tmp_path))
    monkeypatch.delenv("ZK_WORKSPACE_ALLOWED_ROOTS", raising=False)
    src = tmp_path / "core" / "src"
    src.mkdir(parents=True)
    (src / "routes.rs").write_text('''
// 路由与声明不在同一个文件，别名和链式方法都应保留。
use axum::{Router, routing::{get,post}};
use crate::api::{self, create_item as create};
fn router() {
    Router::new().route("/items", get(api::list_items).post(create))
        .route("/ignored", get(|| async {}))
        .route(dynamic_path, get(api::hidden))
        .route("/unresolved", get(other::hidden));
}
#[cfg(test)]
mod tests {
    use axum::routing::get;
    fn mock() { Router::new().route("/mock", get(super::ignored)); }
}
fn ignored() {}
''')
    (src / "api.rs").write_text('''// 业务入口
use crate::store as db;
pub async fn list_items(Query(q): Query<Filter>) -> Vec<Item> { db::fetch().await }
pub async fn create_item() { crate::store::save(); }
pub fn hidden() {}
''')
    (src / "store.rs").write_text('''// 数据层
pub async fn fetch() { process(); }
pub fn save() {}
fn process() {}
pub struct Store<T>(T);
impl<T> Store<T> {
    fn read(&self, value: i32) {
        if value > 0 { self.check() }
        match value { 0 => return, _ => self.check() }
    }
    fn check(&self) {}
}
''')
    for name in ("other/src", "target", "tests", ".hidden"):
        directory = tmp_path / name
        directory.mkdir(parents=True)
        (directory / "store.rs").write_text("fn fetch() {}")
    (src / "store.py").write_text("def fetch(): pass")
    return tmp_path


def test_rust_api_and_graph_cache_match_file_scope_and_aliases(workspace):
    tracer = CodePathTracer(str(workspace))
    endpoints = tracer.scan_api_endpoints(["rust"])
    assert [(e.http_method, e.path, e.handler_function, e.line_number) for e in endpoints] == [
        ("GET", "/items", "list_items", 3), ("POST", "/items", "create_item", 4),
    ]
    assert all(e.language == "rust" for e in endpoints)
    path = tracer.trace_code_path("core/src/api.rs", "list_items")
    assert [n.name for n in path.nodes] == ["list_items", "fetch", "process"]
    assert path.nodes[0].return_type == "Vec<Item>"
    assert endpoints[0].parameters == [{"name": "Query(q)", "type": "Query<Filter>"}]
    assert not tracer.trace_code_path("other/src/store.rs", "list_items").nodes
    assert [n.name for n in tracer.trace_code_path("core/src/store.rs", "Store.read").nodes] == ["read", "check"]
    assert not tracer.scan_api_endpoints(["python"])
    router = workspace / "core/src/routes.rs"
    router.write_text(router.read_text().replace("/items", "/catalog"))
    assert {e.path for e in tracer.scan_api_endpoints()} == {"/catalog"}


def test_rust_sequence_and_control_flow_use_the_selected_route_and_method(workspace):
    seq = SequenceDiagramGenerator(str(workspace)).generate("/items")
    assert "list_items" in seq.mermaid_syntax and "fetch" in seq.mermaid_syntax
    sequence = SequenceDiagramGenerator(str(workspace))
    assert "create_item" not in sequence.generate("GET /items").mermaid_syntax
    assert sequence.generate("DELETE /items").metadata.nodes_count == 0
    generator = FlowChartGenerator(str(workspace))
    assert not generator.generate("tests::mock").metadata.nodes_count
    assert generator.generate("tests::mock", include_tests=True).metadata.nodes_count
    flow = generator.generate("store::Store::read")
    assert flow.metadata.languages_analyzed == ["rust"]
    assert "value" in flow.mermaid_syntax and "match" in flow.mermaid_syntax


@pytest.mark.asyncio
async def test_code_intel_uses_utf8_ranges_for_rust_declarations_and_imports():
    result = await code_intel.parse_code(code_intel.ParseRequest(
        file_path="src/lib.rs",
        content="""// 文件开头包含中文
use std::collections::HashMap;
trait Read { fn read(&self); }
struct Store<T>(T);
impl<T> Store<T> { fn fetch(&self) {} }
fn execute() {}
"""))
    assert result.language == "rust"
    assert result.imports == ["use std::collections::HashMap;"]
    assert {(s.name, s.kind, s.parent) for s in result.symbols} == {
        ("Read", "class", None), ("read", "method", "Read"), ("Store", "class", None),
        ("fetch", "method", "Store"), ("execute", "function", None),
    }
    assert "method fetch (L5-5)" in result.code_map


def test_real_workers_include_rust_advisory_impact_and_complexity(workspace):
    app = FastAPI()
    app.include_router(analysis.router, prefix="/api/analysis")
    app.include_router(code_quality.router, prefix="/api/code-quality")
    common = {"project_root": str(workspace), "analysis_owner": "session:rust"}
    with TestClient(app) as client:
        def post(path, **kwargs):
            response = client.post(path, json={**common, **kwargs, "request_id": str(uuid4())})
            assert response.status_code == 200, response.text
            return response.json()
        endpoints = post("/api/analysis/api-endpoints", languages=["rust"])
        assert {e["handler_function"] for e in endpoints["endpoints"]} == {"list_items", "create_item"}
        changed = post("/api/analysis/change-impact", file_path="core/src/store.rs", changed_lines=[4], depth=3)["data"]
        assert changed["analysis_kind"] == "advisory" and not changed["is_verification_evidence"]
        assert {n["name"] for n in changed["impact_nodes"]} == {"list_items", "fetch", "process"}
        for options in ({}, {"languages": ["rust"]}):
            metrics = post("/api/code-quality/complexity", target_path="core/src", **options)["data"]
            assert metrics["analysis_kind"] == "heuristic" and not metrics["is_verification_evidence"]
            store = next(f for f in metrics["root"]["children"] if f["name"] == "store.rs")
            assert next(m["cc"] for m in store["children"] if m["name"] == "Store.read") == 4


def test_polyglot_name_resolution_waits_for_later_files_and_isolates_languages(tmp_path):
    (tmp_path / "a.py").write_text("from z import fetch\ndef run(): return fetch()")
    (tmp_path / "z.py").write_text("def fetch(): return 1")
    (tmp_path / "a.js").write_text("// 中文\nfunction run() { return fetch() }")
    (tmp_path / "z.js").write_text("function fetch() { return 2 }")
    graph = CallGraphBuilder().build(str(tmp_path))
    assert len(graph.edges) == 2
    for source, dest in graph.edges:
        assert graph.nodes[source]["language"] == graph.nodes[dest]["language"]
        assert graph.nodes[source]["name"] == "run" and graph.nodes[dest]["name"] == "fetch"


def test_spring_routes_read_real_annotations_instead_of_guessing_from_names(tmp_path):
    (tmp_path / "CodePathController.java").write_text('''
// 对照服务端真实路由声明方式，动态路径无法静态确认。
@RestController
@RequestMapping("/api/code-path")
class CodePathController {
    @PostMapping("/endpoints")
    public void scanEndpoints() {}
    @PatchMapping(path = "/data/{id}")
    public void save() {}
    @GetMapping(SETTINGS)
    public void getConfig() {}
}
''')
    endpoints = CodePathTracer(str(tmp_path)).scan_api_endpoints(["java"])
    assert {(e.http_method, e.path, e.handler_function) for e in endpoints} == {
        ("POST", "/api/code-path/endpoints", "scanEndpoints"),
        ("PATCH", "/api/code-path/data/{id}", "save"),
    }
