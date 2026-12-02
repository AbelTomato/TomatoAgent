"""Frozen-bundle runtime hook: skip pydantic's doomed source scan.

pydantic recovers field docstrings by walking the frame stack and calling
``inspect.getmodule()`` for every model class it builds. ``getmodule`` scans all
of ``sys.modules`` on each call, and ``acp.schema`` builds ~600 models, which
costs ~1.7 s of the startup budget inside a bundle.

A PyInstaller bundle ships no ``.py`` files, so ``inspect.findsource()`` can
only fail there. ``extract_docstrings_from_cls`` already treats a missing
source as "no docstrings" (``if not source: return {}``), so short-circuiting
the search is behaviour-preserving — it only removes work that cannot succeed.

This hook is deliberately scoped to the bundle: in a source checkout the scan
still works, and no developer-visible behaviour changes.
"""

import sys

if getattr(sys, "frozen", False):  # pragma: no cover - only runs inside the bundle
    from pydantic._internal import _docs_extraction

    def _no_source(cls):
        return None

    _docs_extraction._extract_source_from_frame = _no_source
