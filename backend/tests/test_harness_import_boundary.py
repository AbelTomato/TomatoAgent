"""The harness must stay importable without the legacy engine.

Without this guard the ACP surface slowly re-acquires FastAPI, SQLite or the
knowledge stack, and the onedir package silently grows back to the old size.
"""

import ast
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
SCANNED = [BACKEND / "app" / "harness", BACKEND / "app" / "acp"]

ALLOWED_APP_PREFIXES = (
    "app.harness",
    "app.acp",
    "app.agent.models",
    "app.llm.streaming",
)
FORBIDDEN_TOP_LEVEL = {"fastapi", "uvicorn", "aiosqlite", "tiktoken"}


def imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            modules.add(node.module)
    return modules


def test_harness_only_imports_the_allowed_surface():
    violations: list[str] = []

    for directory in SCANNED:
        for path in sorted(directory.rglob("*.py")):
            for module in imported_modules(path):
                top_level = module.split(".")[0]
                if top_level in FORBIDDEN_TOP_LEVEL:
                    violations.append(f"{path.name}: {module}")
                elif module == "app":
                    continue
                elif module.startswith("app.") and not module.startswith(
                    ALLOWED_APP_PREFIXES
                ):
                    violations.append(f"{path.name}: {module}")

    assert not violations, "harness crossed the dependency boundary: " + ", ".join(
        violations
    )
