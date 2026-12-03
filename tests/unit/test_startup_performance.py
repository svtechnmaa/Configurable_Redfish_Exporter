"""Bounded startup/import regression test (repair item #1).

Module import (`redfish_collector.routers.prometheus`) loads and validates
the full v2 `Common.yml` at import time, which — before `compile_jsonpath`
was cached — recompiled every JSONPath expression in the schema from
scratch via `jsonpath_ng.ext.parse` (each call rebuilds a PLY lexer/parser).
This runs in a fresh subprocess so the one-time PLY cold-start cost is
actually paid here, not hidden by an already-warm test-process cache.
"""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC_ROOT = REPO_ROOT / "src"


def test_prometheus_router_import_completes_within_bounded_time() -> None:
    started = time.monotonic()
    result = subprocess.run(
        [sys.executable, "-c", "import redfish_collector.routers.prometheus"],
        cwd=REPO_ROOT, env={"PYTHONPATH": str(SRC_ROOT)},
        capture_output=True, text=True, timeout=60,
    )
    elapsed = time.monotonic() - started
    assert result.returncode == 0, f"import failed: {result.stderr}"
    # `jsonpath_ng.ext`'s first parse() in a brand-new process pays a real,
    # unavoidable one-time PLY grammar/lexer table construction cost on this
    # environment (observed 20-40s cold; see project memory
    # "jsonpath-parse-cost-dominates") — this bound is NOT meant to catch
    # that fixed cost. It catches the actual regression this fix prevents:
    # `compile_jsonpath` recompiling the SAME expression repeatedly rather
    # than once. Without the cache, `Common.yml` alone (~18 JSONPath
    # expressions) would each independently pay meaningful parse overhead
    # on top of the shared cold start, and every vendor-model file adds
    # more; that additive cost is what pushes this over the bound if the
    # cache regresses, not the fixed one-time cold start alone.
    assert elapsed < 45.0, f"module import took {elapsed:.2f}s — startup regression"
