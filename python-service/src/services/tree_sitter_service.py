"""
tree-sitter 语法解析引擎 — §4.14.1

50+ 语言的统一 AST 接口，用于符号提取、代码导航和 LLM 上下文构建。
与 LSP 互补: tree-sitter 直接在进程内解析（轻量级），适合快速符号提取。
"""

import logging
from dataclasses import dataclass
from typing import Optional

logger = logging.getLogger(__name__)

try:
    import tree_sitter_languages
    from tree_sitter import Parser, Node

    _TREE_SITTER_AVAILABLE = True

    # 检测 tree-sitter 版本以选择正确的 API
    _ts_version = "unknown"
    _ts_langs_version = "unknown"
    try:
        import importlib.metadata
        _ts_version = importlib.metadata.version("tree-sitter")
        _ts_langs_version = importlib.metadata.version("tree-sitter-languages")
    except Exception:
        pass
    _ts_major_minor = tuple(int(x) for x in _ts_version.split(".")[:2]) if _ts_version != "unknown" else (0, 21)
    logger.info(f"tree-sitter {_ts_version} + tree-sitter-languages {_ts_langs_version} loaded")

    # 尝试导入 Language 类（0.21.x 兼容性需要）
    _Language = None
    try:
        from tree_sitter import Language as _Language  # type: ignore
    except ImportError:
        pass

except ImportError as _import_err:
    _TREE_SITTER_AVAILABLE = False
    _ts_major_minor = (0, 0)
    _ts_version = "not installed"
    _Language = None
    Parser = None  # type: ignore
    Node = None  # type: ignore
    logger.warning(f"tree-sitter not available: {_import_err}")


@dataclass
class SymbolInfo:
    name: str
    kind: str          # "function" | "class" | "method" | "variable" | "import"
    start_line: int
    end_line: int
    docstring: Optional[str] = None
    parent: Optional[str] = None  # 所属类名 (方法时)


class TreeSitterService:
    """tree-sitter 语法解析引擎 — 50+ 语言的统一 AST 接口"""

    # 已加载的 parser 缓存 (语言名 -> Parser 实例)
    _parsers: dict = {}

    # 文件扩展名 -> tree-sitter 语言名
    LANG_MAP = {
        ".py": "python", ".js": "javascript", ".ts": "typescript",
        ".tsx": "tsx", ".jsx": "javascript", ".java": "java",
        ".go": "go", ".rs": "rust", ".rb": "ruby", ".cpp": "cpp",
        ".c": "c", ".cs": "c_sharp", ".kt": "kotlin", ".swift": "swift",
        ".php": "php", ".scala": "scala", ".lua": "lua", ".r": "r",
    }

    # 各语言的函数/类定义 node type
    FUNCTION_TYPES = {
        "function_definition", "function_declaration", "method_definition",
        "method_declaration", "arrow_function", "function_item", "function_signature_item",
    }
    CLASS_TYPES = {
        "class_definition", "class_declaration", "class_specifier",
        "struct_item", "enum_item", "trait_item", "union_item",
    }
    IMPORT_TYPES = {
        "import_statement", "import_from_statement", "import_declaration",
        "use_declaration", "extern_crate_declaration",
    }

    def __init__(self) -> None:
        self._parsers: dict[str, "Parser"] = {}

    @staticmethod
    def is_available() -> bool:
        return _TREE_SITTER_AVAILABLE

    def get_parser(self, language: str) -> "Parser":
        """获取或创建语言 parser (延迟加载，兼容 tree-sitter 0.21.x 和 0.22.x+)"""
        if not _TREE_SITTER_AVAILABLE:
            raise RuntimeError(
                "tree-sitter not installed. Run: pip install tree-sitter==0.21.3 tree-sitter-languages==1.10.2"
            )
        if language not in self._parsers:
            try:
                lang = tree_sitter_languages.get_language(language)
            except Exception as e:
                raise ValueError(f"Unsupported language: {language}") from e

            parser = self._create_parser(lang, language)
            self._parsers[language] = parser
            logger.debug(f"Parser created for language: {language} (tree-sitter {_ts_version})")
        return self._parsers[language]

    @staticmethod
    def _create_parser(lang, language_name: str) -> "Parser":
        """
        多策略兜底创建 Parser — 处理 tree-sitter 0.21.x/0.22.x+ 和
        tree-sitter-languages 返回值类型差异（Language 对象 vs 原始指针）。

        策略顺序:
          1. 0.22.x+ 单参数构造 Parser(lang)
          2. 0.21.x 两步法 Parser() + set_language(lang)
          3. 用 Language 类包装原始指针后 set_language
          4. 反向兜底: 对 0.21.x 尝试单参数构造
        """
        errors: list[str] = []

        # --- 策略 1: tree-sitter 0.22.x+ 单参数构造 ---
        if _ts_major_minor >= (0, 22):
            try:
                return Parser(lang)
            except (TypeError, Exception) as e:
                errors.append(f"Parser(lang): {e}")

        # --- 策略 2: tree-sitter 0.21.x 两步法 ---
        try:
            parser = Parser()
            parser.set_language(lang)
            return parser
        except (TypeError, Exception) as e:
            errors.append(f"Parser().set_language(lang): {e}")

        # --- 策略 3: 用 Language 类包装原始指针 ---
        # tree-sitter-languages.get_language() 可能返回原始 C 指针，
        # 部分 tree-sitter 0.21.x 构建要求 Language 对象
        if _Language is not None:
            try:
                if not isinstance(lang, _Language):
                    lang_wrapped = _Language(lang)
                    parser = Parser()
                    parser.set_language(lang_wrapped)
                    return parser
            except (TypeError, Exception) as e:
                errors.append(f"Language(lang) wrapper: {e}")

        # --- 策略 4: 反向兜底 ---
        try:
            return Parser(lang)
        except (TypeError, Exception) as e:
            errors.append(f"Parser(lang) fallback: {e}")

        raise RuntimeError(
            f"Failed to create parser for '{language_name}' with tree-sitter {_ts_version}. "
            f"Attempts: {'; '.join(errors)}. "
            f"Fix: pip install --force-reinstall tree-sitter==0.21.3 tree-sitter-languages==1.10.2"
        )

    def language_for_extension(self, ext: str) -> Optional[str]:
        """根据文件扩展名返回 tree-sitter 语言名"""
        return self.LANG_MAP.get(ext)

    def parse(self, code: str, language: str):
        """解析代码，返回 AST 根节点"""
        parser = self.get_parser(language)
        tree = parser.parse(bytes(code, "utf-8"))
        return tree.root_node

    def extract_symbols(self, code: str, language: str) -> list[SymbolInfo]:
        """从 AST 提取所有符号 — 用于 LLM 上下文的代码地图"""
        root = self.parse(code, language)
        symbols: list[SymbolInfo] = []
        self._walk_symbols(root, code, symbols, parent=None)
        return symbols

    def extract_imports(self, code: str, language: str) -> list[str]:
        """提取 import 语句 — 用于依赖关系分析"""
        root = self.parse(code, language)
        imports: list[str] = []
        self._walk_imports(root, code, imports)
        return imports

    def build_code_map(self, code: str, language: str) -> str:
        """生成代码地图摘要 — 紧凑的符号概览，节省 LLM token"""
        symbols = self.extract_symbols(code, language)
        lines: list[str] = []
        for s in symbols:
            indent = "  " if s.parent else ""
            doc = f" — {s.docstring[:50]}..." if s.docstring else ""
            lines.append(f"{indent}{s.kind} {s.name} (L{s.start_line}-{s.end_line}){doc}")
        return "\n".join(lines)

    @staticmethod
    def declaration_name(node) -> Optional[str]:
        """Read tree-sitter's UTF-8 byte range without indexing a Unicode string."""
        if node.type == "impl_item":
            name = node.child_by_field_name("type")
            if name and name.type == "generic_type":
                name = name.child_by_field_name("type")
        elif node.type == "arrow_function" and node.parent and node.parent.type == "variable_declarator":
            name = node.parent.child_by_field_name("name")
        else:
            name = node.child_by_field_name("name")
        return name.text.decode("utf-8") if name else None

    def _walk_symbols(self, node, code: str, symbols: list[SymbolInfo],
                      parent: Optional[str]) -> None:
        """递归遍历 AST 提取符号"""
        node_type = node.type

        if node_type in self.FUNCTION_TYPES:
            name = self.declaration_name(node)
            if name:
                kind = "method" if parent else "function"
                symbols.append(SymbolInfo(
                    name=name, kind=kind,
                    start_line=node.start_point[0] + 1,
                    end_line=node.end_point[0] + 1,
                    parent=parent,
                ))

        elif node_type == "impl_item":
            parent = self.declaration_name(node)
        elif node_type in self.CLASS_TYPES:
            class_name = self.declaration_name(node)
            if class_name:
                symbols.append(SymbolInfo(
                    name=class_name, kind="class",
                    start_line=node.start_point[0] + 1,
                    end_line=node.end_point[0] + 1,
                ))
                # 递归查找类内方法
                for child in node.children:
                    self._walk_symbols(child, code, symbols, parent=class_name)
                return  # 已处理子节点

        for child in node.children:
            self._walk_symbols(child, code, symbols, parent=parent)

    def _walk_imports(self, node, code: str, imports: list[str]) -> None:
        """递归遍历 AST 提取 import 语句"""
        if node.type in self.IMPORT_TYPES:
            text = node.text.decode("utf-8").strip()
            imports.append(text)
            return
        for child in node.children:
            self._walk_imports(child, code, imports)
