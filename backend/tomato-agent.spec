# -*- mode: python ; coding: utf-8 -*-
"""PyInstaller spec for the tomato-agent ACP harness.

onedir, Windows x64, Python 3.12. The only product surface is
``tomato-agent acp``; everything else in ``app`` is either unreachable from
``app/cli.py`` or explicitly excluded below.

Build (from ``backend/``, Windows Python 3.12):

    pyinstaller --clean --noconfirm tomato-agent.spec

Output: ``backend/dist/tomato-agent/tomato-agent.exe`` plus its ``_internal``
directory. The whole folder is what TomatoDesk ships in ``bundle.resources``.
"""

from pathlib import Path

BACKEND = Path(SPECPATH).resolve()
ENTRY = BACKEND / "app" / "cli.py"

# Hard floor: the legacy HTTP engine and its storage stack must never ship.
# ``mcp`` is here too: the harness speaks the stdio transport directly
# (app/harness/mcp.py), so the SDK and the ASGI server stack it drags in
# (starlette, sse-starlette, pyjwt, opentelemetry) stay out of the bundle.
FORBIDDEN = [
    "fastapi",
    "uvicorn",
    "starlette",
    "sse_starlette",
    "aiosqlite",
    "tiktoken",
    "tiktoken_ext",
    "mcp",
    "mcp_types",
]

# Legacy engine modules: unreachable from the entry point today, listed so a
# stray import fails the build instead of silently growing the artifact.
LEGACY = [
    "app.api",
    "app.application",
    "app.assistant",
    "app.artifacts",
    "app.config_file",
    "app.dependencies",
    "app.desktop",
    "app.engine",
    "app.evals",
    "app.execution",
    "app.github",
    "app.knowledge",
    "app.layered_memory",
    "app.main",
    "app.memory",
    "app.observability",
    "app.projects",
    "app.runs",
    "app.sessions",
    "app.settings",
    "app.workspaces",
    "app.writing",
]

TOOLING = ["pytest", "pytest_asyncio", "IPython", "tkinter", "matplotlib"]

EXCLUDES = FORBIDDEN + LEGACY + TOOLING

a = Analysis(
    [str(ENTRY)],
    pathex=[str(BACKEND)],
    binaries=[],
    datas=[],
    hiddenimports=[],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[str(BACKEND / "rthook_frozen_inspect.py")],
    excludes=EXCLUDES,
    noarchive=False,
    optimize=0,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name="tomato-agent",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=True,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
)

coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=False,
    upx_exclude=[],
    name="tomato-agent",
)
