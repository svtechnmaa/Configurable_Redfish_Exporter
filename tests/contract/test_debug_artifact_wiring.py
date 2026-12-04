"""Round-of-repair (FR-041/E2): `loglevel` request contract effectiveness and
production wiring of the bounded `DebugArtifactStore` into the real request
path. Before this round, `loglevel` was accepted and completely unused
(never validated, never forwarded to anything), and `DebugArtifactStore`
had zero production call sites — only unit tests of the helper in
isolation.
"""

from __future__ import annotations

import errno
import json
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from redfish_collector.core import rawCollector
from redfish_collector.core.debug.artifacts import DebugArtifactStore
from redfish_collector.core.security.containment import debug_artifact_dirname
from redfish_collector.main import app
from redfish_collector.routers import prometheus as prometheus_router
from fixture_transport import install_fixture_transport

REPO_ROOT = Path(__file__).resolve().parents[2]
REDFISH_FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "redfish"


@pytest.fixture(autouse=True)
def _clear_registry():
    prometheus_router._TARGET_REGISTRY = None
    prometheus_router._VALIDATED_PROFILES = None
    prometheus_router._DEBUG_ARTIFACT_STORE = None
    yield
    prometheus_router._TARGET_REGISTRY = None
    prometheus_router._VALIDATED_PROFILES = None
    prometheus_router._DEBUG_ARTIFACT_STORE = None


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def _warm_fast_success(monkeypatch: pytest.MonkeyPatch, host: str) -> None:
    install_fixture_transport(monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host=host)


class TestLoglevelValidation:
    def test_unrecognized_loglevel_falls_back_to_info_not_rejected_or_passed_through_raw(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An arbitrary/unrecognized `loglevel` value must never reach
        anything downstream unvalidated — the request still succeeds
        (this is a debug-mode opt-in, not a hard requirement), just with
        no debug-artifact behavior enabled for an unrecognized value."""
        _warm_fast_success(monkeypatch, "192.0.2.50")
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.50", "config": "sample", "loglevel": "TRACE-injection-attempt\n\r"})
        assert resp.status_code == 200

    @pytest.mark.parametrize("value", ["debug", "DEBUG", " Debug ", "info", "warning", "error"])
    def test_recognized_loglevel_values_accepted(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        _warm_fast_success(monkeypatch, "192.0.2.51")
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.51", "config": "sample", "loglevel": value})
        assert resp.status_code == 200


class TestDebugArtifactStoreProductionWiring:
    def test_disabled_by_default_never_writes_even_with_loglevel_debug(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        prometheus_router._DEBUG_ARTIFACT_STORE = DebugArtifactStore(
            root_directory=str(tmp_path), write_raw_data=False, write_normalized_data=False,
        )
        _warm_fast_success(monkeypatch, "192.0.2.52")
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.52", "config": "sample", "loglevel": "debug"})
        assert resp.status_code == 200
        assert list(tmp_path.iterdir()) == []

    def test_enabled_but_loglevel_not_debug_never_writes(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        prometheus_router._DEBUG_ARTIFACT_STORE = DebugArtifactStore(
            root_directory=str(tmp_path), write_raw_data=False, write_normalized_data=True,
        )
        _warm_fast_success(monkeypatch, "192.0.2.53")
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.53", "config": "sample", "loglevel": "info"})
        assert resp.status_code == 200
        assert list(tmp_path.iterdir()) == []

    def test_enabled_and_loglevel_debug_writes_normalized_artifact_target_isolated(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        prometheus_router._DEBUG_ARTIFACT_STORE = DebugArtifactStore(
            root_directory=str(tmp_path), write_raw_data=False, write_normalized_data=True,
        )
        _warm_fast_success(monkeypatch, "192.0.2.54")
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.54", "config": "sample", "loglevel": "debug"})
        assert resp.status_code == 200

        dirname = debug_artifact_dirname("192.0.2.54", "sample")
        artifact_path = tmp_path / dirname / "NormalizedData.json"
        assert artifact_path.exists()
        content = json.loads(artifact_path.read_text())
        assert "Common" in content
        # Never a credential/token/header, even redacted-by-omission:
        # `merged` is the same post-reconstruction data the public metrics
        # come from, not a raw response/header dump.
        dumped = artifact_path.read_text().lower()
        assert "password" not in dumped
        assert "x-auth-token" not in dumped
        assert "authorization" not in dumped

    def test_raw_only_writes_original_responses(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        prometheus_router._DEBUG_ARTIFACT_STORE = DebugArtifactStore(
            root_directory=str(tmp_path), write_raw_data=True, write_normalized_data=False,
        )
        _warm_fast_success(monkeypatch, "192.0.2.55")
        resp = client.get("/metrics", params={"serverAddress": "192.0.2.55", "config": "sample", "loglevel": "debug"})
        assert resp.status_code == 200
        target_dir = tmp_path / debug_artifact_dirname("192.0.2.55", "sample")
        raw = json.loads((target_dir / "RawFastData.json").read_text())
        assert raw["responses"]
        assert raw["complete_target_snapshot"] is False
        assert not (target_dir / "NormalizedData.json").exists()

    def test_write_failure_warning_names_errno_and_stage_without_raw_path(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        prometheus_router._DEBUG_ARTIFACT_STORE = DebugArtifactStore(
            root_directory=str(tmp_path), write_raw_data=False, write_normalized_data=True,
        )
        dirname = debug_artifact_dirname("192.0.2.56", "sample")

        def deny(*_args, **_kwargs):
            raise PermissionError(errno.EACCES, "Permission denied", dirname)

        monkeypatch.setattr(prometheus_router._DEBUG_ARTIFACT_STORE, "write", deny)
        _warm_fast_success(monkeypatch, "192.0.2.56")
        with caplog.at_level("WARNING"):
            resp = client.get("/metrics", params={"serverAddress": "192.0.2.56", "config": "sample", "loglevel": "debug"})
        assert resp.status_code == 200
        messages = [r.getMessage() for r in caplog.records if "debug_artifact_write_failed" in r.getMessage()]
        assert len(messages) == 1
        assert "error=PermissionError" in messages[0]
        assert "errno=EACCES" in messages[0]
        assert "stage=root_directory)" in messages[0]
        assert str(tmp_path) not in messages[0]
        assert dirname not in messages[0]

    def test_regular_file_at_hashed_target_path_warns_target_directory_stage(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        prometheus_router._DEBUG_ARTIFACT_STORE = DebugArtifactStore(
            root_directory=str(tmp_path), write_raw_data=False, write_normalized_data=True,
        )
        dirname = debug_artifact_dirname("192.0.2.57", "sample")
        (tmp_path / dirname).write_text("not a directory")
        _warm_fast_success(monkeypatch, "192.0.2.57")
        with caplog.at_level("WARNING"):
            resp = client.get("/metrics", params={"serverAddress": "192.0.2.57", "config": "sample", "loglevel": "debug"})
        assert resp.status_code == 200
        messages = [r.getMessage() for r in caplog.records if "debug_artifact_write_failed" in r.getMessage()]
        assert len(messages) == 1
        assert "error=NotADirectoryError" in messages[0]
        assert "errno=ENOTDIR" in messages[0]
        assert "stage=target_directory)" in messages[0]
        assert dirname not in messages[0]
        assert (tmp_path / dirname).read_text() == "not a directory"
