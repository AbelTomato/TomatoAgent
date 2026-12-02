"""Packaging contract for the ``tomato-agent`` onedir bundle (M4.5).

The build itself is a Windows 3.12 step and cannot run inside the test suite, so
these tests lock the *shape* of ``tomato-agent.spec``: onedir output, the CLI as
the only entry point, and the legacy HTTP stack excluded. A regression here is
what would silently re-grow the artifact past the 60 MB budget.

Run ``python scripts/verify_package.py`` against a real build to check the
numbers (handshake latency, size, no FastAPI files on disk).
"""

from __future__ import annotations

import ast
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
SPEC = BACKEND / "tomato-agent.spec"

FORBIDDEN = {"fastapi", "uvicorn", "aiosqlite", "tiktoken", "mcp"}


def spec_tree() -> ast.Module:
    return ast.parse(SPEC.read_text(encoding="utf-8"))


def literal_list(tree: ast.Module, name: str) -> list[str]:
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == name for target in node.targets
        ):
            return [element.value for element in node.value.elts]  # type: ignore[attr-defined]
    raise AssertionError(f"{name} is not a literal list in tomato-agent.spec")


def call(tree: ast.Module, name: str) -> ast.Call:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == name:
            return node
    raise AssertionError(f"{name}() is missing from tomato-agent.spec")


def keyword(node: ast.Call, name: str) -> ast.expr | None:
    for item in node.keywords:
        if item.arg == name:
            return item.value
    return None


def test_spec_exists_next_to_the_backend():
    assert SPEC.is_file()


def test_entry_point_is_the_cli():
    analysis = call(spec_tree(), "Analysis")
    entry = analysis.args[0]
    assert isinstance(entry, ast.List)
    source = SPEC.read_text(encoding="utf-8")
    assert 'ENTRY = BACKEND / "app" / "cli.py"' in source
    assert "[str(ENTRY)]" in source


def test_build_is_onedir_not_onefile():
    tree = spec_tree()
    exe = call(tree, "EXE")
    excluded = keyword(exe, "exclude_binaries")
    assert isinstance(excluded, ast.Constant) and excluded.value is True
    # onedir means binaries and data live in COLLECT, not inside the executable.
    exe_attributes = {argument.attr for argument in exe.args if isinstance(argument, ast.Attribute)}
    assert "binaries" not in exe_attributes
    assert "datas" not in exe_attributes
    call(tree, "COLLECT")


def test_legacy_http_stack_is_excluded():
    tree = spec_tree()
    excluded = set(literal_list(tree, "FORBIDDEN")) | set(literal_list(tree, "LEGACY"))
    missing = FORBIDDEN - excluded
    assert not missing, f"spec must exclude {sorted(missing)}"
    # The legacy engine is imported by nothing reachable, but listing it keeps a
    # stray import from quietly pulling FastAPI back in.
    assert {"app.api", "app.application", "app.settings", "app.desktop"} <= excluded


def _flatten_names(node: ast.expr) -> set[str]:
    if isinstance(node, ast.Name):
        return {node.id}
    if isinstance(node, ast.BinOp):
        return _flatten_names(node.left) | _flatten_names(node.right)
    raise AssertionError(f"unexpected excludes expression: {ast.dump(node)}")


def test_excludes_cover_forbidden_and_legacy_lists():
    tree = spec_tree()
    node = next(
        item
        for item in tree.body
        if isinstance(item, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == "EXCLUDES" for t in item.targets)
    )
    assert _flatten_names(node.value) == {"FORBIDDEN", "LEGACY", "TOOLING"}


def test_bundle_keeps_a_console_window_for_stdio():
    exe = call(spec_tree(), "EXE")
    console = keyword(exe, "console")
    assert isinstance(console, ast.Constant) and console.value is True
