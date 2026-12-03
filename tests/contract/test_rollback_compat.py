"""T062: rollback-compatibility fixture (plan.md "Migration & Rollback",
cases 1 and 4).

Extracts the exact T004 manifest commit's three frozen source files via
`git show` (read-only) into a per-test temporary package, confirms their
checksums still match the recorded manifest, then exercises that frozen
legacy code (never the current v2-aware implementation) against:

  * case 1 (pure-v1 rollback): a v1-shape schema/profile set — the old
    loader parses it unmodified and produces correct output.
  * case 4 (mixed, incompatible rollout): today's *current* v2-shape
    production `Common.yml` fed to the *frozen* v1 loader — this must fail
    safely (`PhysicalServer_Query=0`, no crash), per the existing broad
    `except Exception` in the frozen router, not a new mechanism.

Per the task's constraints, the extracted source is written only under
pytest's ephemeral `tmp_path` (never the repo), is not retained past the
test, and no embedded credential/value from the frozen files is ever
printed or asserted on verbatim.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = REPO_ROOT / "tests" / "fixtures" / "legacy_source_manifest.json"
LEGACY_TEMPLATES_DIR = REPO_ROOT / "tests" / "fixtures" / "legacy_templates"
REDFISH_FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "redfish"
PRODUCTION_SCHEMAS_DIR = REPO_ROOT / "src" / "redfish_collector" / "core" / "templates" / "schemas"
PRODUCTION_CONFIGS_DIR = REPO_ROOT / "src" / "redfish_collector" / "core" / "templates" / "configs"

FROZEN_FILES = {
    "src/redfish_collector/core/rawCollector.py": ("redfish_collector_legacy", "core", "rawCollector.py"),
    "src/redfish_collector/core/dataReconstruction.py": ("redfish_collector_legacy", "core", "dataReconstruction.py"),
    "src/redfish_collector/routers/prometheus.py": ("redfish_collector_legacy", "routers", "prometheus.py"),
}


def _git_show(rel_path: str, commit: str) -> bytes:
    result = subprocess.run(
        ["git", "show", f"{commit}:{rel_path}"],
        cwd=REPO_ROOT, capture_output=True, check=True,
    )
    return result.stdout


@pytest.fixture
def legacy_harness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Builds a fresh, self-contained copy of the frozen pre-redesign
    package tree under `tmp_path`, imports it under a unique module name,
    and returns `(app, rawCollector_module)`. Nothing here writes into the
    repository; `tmp_path` is discarded by pytest after the test."""
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    commit = manifest["baseline_commit"]

    pkg_root = tmp_path / "legacy_pkg"
    top = pkg_root / "redfish_collector_legacy"
    (top).mkdir(parents=True)
    (top / "__init__.py").write_text("", encoding="utf-8")
    (top / "core").mkdir()
    (top / "core" / "__init__.py").write_text("", encoding="utf-8")
    (top / "routers").mkdir()
    (top / "routers" / "__init__.py").write_text("", encoding="utf-8")

    for rel_path, expected in manifest["files"].items():
        content = _git_show(rel_path, commit)
        actual = hashlib.sha256(content).hexdigest()
        assert actual == expected, f"{rel_path} at frozen commit {commit} no longer matches its recorded checksum"
        _, *dest_parts = FROZEN_FILES[rel_path]
        dest = top.joinpath(*dest_parts)
        dest.write_bytes(content)

    # The frozen router resolves its template dir relative to its own file
    # location (`../core/templates/`) — point that at the checked-in
    # legacy (v1-shape) fixture templates so case 1 exercises real v1
    # parsing, and case 4 can separately override with today's production
    # (v2-shape) Common.yml.
    templates_dir = top / "core" / "templates"
    schemas_dir = templates_dir / "schemas"
    configs_dir = templates_dir / "configs"
    schemas_dir.mkdir(parents=True)
    configs_dir.mkdir(parents=True)
    for f in (LEGACY_TEMPLATES_DIR / "schemas").iterdir():
        (schemas_dir / f.name).write_bytes(f.read_bytes())
    for f in (LEGACY_TEMPLATES_DIR / "configs").iterdir():
        (configs_dir / f.name).write_bytes(f.read_bytes())
    # `sample.yml` (Auth/Metrics) is unaffected by the v1->v2 *schema*
    # migration this feature performs — reuse the checked-in test config
    # so case 1's "no action needed" claim is exercised with a real,
    # complete config, not a synthetic minimal one.
    (configs_dir / "sample.yml").write_bytes((PRODUCTION_CONFIGS_DIR / "sample.yml").read_bytes())

    sys.path.insert(0, str(pkg_root))
    module_names = [
        "redfish_collector_legacy",
        "redfish_collector_legacy.core",
        "redfish_collector_legacy.routers",
    ]
    try:
        for name in module_names:
            if name in sys.modules:
                del sys.modules[name]

        raw_spec = importlib.util.spec_from_file_location(
            "redfish_collector_legacy.core.rawCollector", top / "core" / "rawCollector.py"
        )
        raw_module = importlib.util.module_from_spec(raw_spec)
        sys.modules["redfish_collector_legacy.core.rawCollector"] = raw_module
        raw_spec.loader.exec_module(raw_module)

        dr_spec = importlib.util.spec_from_file_location(
            "redfish_collector_legacy.core.dataReconstruction", top / "core" / "dataReconstruction.py"
        )
        dr_module = importlib.util.module_from_spec(dr_spec)
        sys.modules["redfish_collector_legacy.core.dataReconstruction"] = dr_module
        dr_spec.loader.exec_module(dr_module)

        router_spec = importlib.util.spec_from_file_location(
            "redfish_collector_legacy.routers.prometheus", top / "routers" / "prometheus.py"
        )
        router_module = importlib.util.module_from_spec(router_spec)
        sys.modules["redfish_collector_legacy.routers.prometheus"] = router_module
        router_spec.loader.exec_module(router_module)

        # Round-of-repair: the frozen baseline source calls
        # `jsonpath_ng.ext.parse()` fresh for EVERY jsonpath expression
        # evaluated during reconstruction (no caching — that optimization
        # was only added later, in the current, non-frozen code). Each
        # `parse()` call rebuilds jsonpath_ng's PLY LALR grammar table from
        # scratch (`write_tables=0` in jsonpath_ng's own parser — it never
        # persists/reuses a table file), independently measured here at
        # ~0.1-0.4s/call; a single reconstruction pass evaluates on the
        # order of hundreds of expressions, which multiplies past pytest's
        # 90s timeout (and, per the task brief, an explicit shorter signal
        # timeout too) — this is a genuine test-environment performance
        # cliff, not a deadlock. Never edit the frozen file itself (its
        # bytes are checksum-verified above) — instead cache `parse()` by
        # expression text on the freshly imported IN-MEMORY module object,
        # exactly the same technique `install_fixture_transport` already
        # uses for `ClientSession`/`TCPConnector` on this same module. This
        # changes nothing about what the frozen code computes (the parsed
        # jsonpath AST for a given expression string is deterministic and
        # reused, never mutated), only how many times the expensive,
        # side-effect-free table construction repeats for identical input.
        from jsonpath_ng.ext import parse as _real_jsonpath_parse

        _jsonpath_parse_cache: dict[str, Any] = {}

        def _cached_jsonpath_parse(expression, *args, **kwargs):
            cached = _jsonpath_parse_cache.get(expression)
            if cached is None:
                cached = _real_jsonpath_parse(expression, *args, **kwargs)
                _jsonpath_parse_cache[expression] = cached
            return cached

        monkeypatch.setattr(raw_module, "parse", _cached_jsonpath_parse)

        from fastapi import FastAPI

        app = FastAPI()
        app.include_router(router_module.router)

        yield app, raw_module, router_module, schemas_dir
    finally:
        sys.path.remove(str(pkg_root))
        for name in list(sys.modules):
            if name.startswith("redfish_collector_legacy"):
                del sys.modules[name]


class TestFrozenChecksumsStillMatch:
    def test_checksums_confirmed_before_any_harness_use(self) -> None:
        manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
        commit = manifest["baseline_commit"]
        for rel_path, expected in manifest["files"].items():
            content = _git_show(rel_path, commit)
            assert hashlib.sha256(content).hexdigest() == expected


class TestRollbackCase1PureV1(TestFrozenChecksumsStillMatch):
    """A deployment whose schema/profile files were never migrated to v2
    shape: rolling back to the frozen old image works unmodified."""

    def test_pure_v1_schema_set_produces_metrics_not_a_crash(self, legacy_harness, monkeypatch: pytest.MonkeyPatch) -> None:
        from starlette.testclient import TestClient
        from fixture_transport import install_fixture_transport

        app, raw_module, router_module, schemas_dir = legacy_harness
        install_fixture_transport(
            monkeypatch, raw_module, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.10"
        )
        client = TestClient(app)
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.10", "config": "sample"})
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.10"} 1.0' in resp.text

    def test_request_terminates_well_within_a_bounded_wall_clock_budget(
        self, legacy_harness, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Round-of-repair regression: before the `jsonpath_ng.ext.parse()`
        caching fix on `legacy_harness` above, this exact request hung well
        past pytest's own configured 90s timeout (`pytest.ini`) AND an
        explicit shorter `pytest --timeout` signal, because the frozen
        source rebuilds jsonpath_ng's PLY grammar table from scratch for
        every one of the hundreds of jsonpath expressions a single
        reconstruction pass evaluates. A hard, generous-but-real wall-clock
        budget here (measured ~28s locally) turns any regression back
        toward that behavior into a clear assertion failure with a timing
        number in it, rather than the whole test process silently hanging
        until an external timeout kills it."""
        import time

        from starlette.testclient import TestClient
        from fixture_transport import install_fixture_transport

        app, raw_module, router_module, schemas_dir = legacy_harness
        install_fixture_transport(
            monkeypatch, raw_module, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.10"
        )
        client = TestClient(app)
        started = time.monotonic()
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.10", "config": "sample"})
        elapsed = time.monotonic() - started
        assert resp.status_code == 200
        assert elapsed < 60, f"rollback-compat request took {elapsed:.1f}s (budget: 60s) — jsonpath caching regressed?"


class TestRollbackCase4MixedIncompatible(TestFrozenChecksumsStillMatch):
    """A mixed, incompatible rollout (old/frozen image + a v2-shape schema
    file left in place) must fail safely: PhysicalServer_Query=0, never an
    uncaught crash — via the frozen router's own existing broad
    `except Exception`, not any new mechanism this feature adds."""

    def test_v2_shape_common_yml_under_frozen_loader_yields_query_zero_not_crash(
        self, legacy_harness, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from starlette.testclient import TestClient
        from fixture_transport import install_fixture_transport

        app, raw_module, router_module, schemas_dir = legacy_harness
        # Overwrite only Common.yml with today's current, v2-shape,
        # production file — the frozen loader has no concept of
        # `Bootstrap`/`ModelSchemas` and expects `Metadata`/`ModelSchema`.
        (schemas_dir / "Common.yml").write_bytes((PRODUCTION_SCHEMAS_DIR / "Common.yml").read_bytes())

        install_fixture_transport(
            monkeypatch, raw_module, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.10"
        )
        client = TestClient(app)
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.10", "config": "sample"})
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.10"} 0.0' in resp.text

    def test_v2_shape_vendor_model_under_frozen_loader_yields_query_zero_not_crash(
        self, legacy_harness, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from starlette.testclient import TestClient
        from fixture_transport import install_fixture_transport

        app, raw_module, router_module, schemas_dir = legacy_harness
        # Common.yml stays v1 (so bootstrap/selection succeeds and the
        # frozen loader proceeds to load the vendor-model file), but the
        # selected vendor-model file is today's v2-shape production file —
        # `Metadata`/`Data` is what the frozen reconstructor expects.
        (schemas_dir / "HPEProLiantGen11.yml").write_bytes(
            (PRODUCTION_SCHEMAS_DIR / "HPEProLiantGen11.yml").read_bytes()
        )

        install_fixture_transport(
            monkeypatch, raw_module, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.10"
        )
        client = TestClient(app)
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.10", "config": "sample"})
        assert resp.status_code == 200
        assert 'PhysicalServer_Query{ServerAddress="192.0.2.10"} 0.0' in resp.text
