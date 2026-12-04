import json
from types import SimpleNamespace

import pytest

from redfish_collector.core.debug.artifacts import DebugArtifactError, DebugArtifactStore
from redfish_collector.core.debug.raw_capture import RawAttempt, RawCapture, _redact


def observer(tmp_path, **bounds):
    store = DebugArtifactStore(root_directory=str(tmp_path), write_raw_data=True, **bounds)
    capture = RawCapture(store, ("192.0.2.1", "sample"), "cycle", "fast")
    context = SimpleNamespace(is_live=lambda: True)
    target = SimpleNamespace(active_cycle=context)
    return RawAttempt(capture, context, target, {"id": 1, "lane": "fast"})


def observe(attempt, body, **kwargs):
    attempt.observe(kwargs.get("url", "/redfish/v1/Systems/1"), body, "known-token", "192.0.2.1", "cycle")


def test_redaction_preserves_nested_json_and_metadata():
    body = {"@odata.id": "/redfish/v1/Systems/1#/Sensors/0", "Oem": [{
        "Password": "p", "session_token": "s", "Set-Cookie": "c", "ClientSecret": "k",
        "PrivateKey": "key", "opaque": "known-token", "Url": "https://u:p@bmc/x?secret=s",
        "Id": "original", "Reading": 42,
    }]}
    result = _redact(body, "known-token")
    assert result["@odata.id"] == "/redfish/v1/Systems/1"
    assert body["@odata.id"] == "/redfish/v1/Systems/1#/Sensors/0"
    assert result["Oem"][0]["Reading"] == 42
    for key in ("Password", "session_token", "Set-Cookie", "ClientSecret", "PrivateKey", "opaque"):
        assert result["Oem"][0][key] == "***REDACTED***"
    assert result["Oem"][0]["Url"] == "https://bmc/x"
    assert body["Oem"][0]["Password"] == "p"


def test_capture_copies_before_mapping_and_preserves_duplicate_uris(tmp_path):
    attempt = observer(tmp_path)
    body = {"Oem": {"value": [1, 2]}}
    observe(attempt, body)
    body["Oem"]["value"].append(3)
    observe(attempt, body)
    assert attempt.capture.responses[0]["body"]["Oem"]["value"] == [1, 2]
    assert len(attempt.capture.responses) == 2


@pytest.mark.parametrize("late", ["closed", "replaced", "not_live", "wrong_target", "wrong_cycle"])
def test_late_or_other_target_observation_is_discarded(tmp_path, late):
    attempt = observer(tmp_path)
    if late == "closed":
        attempt.closed = True
    if late == "replaced":
        attempt.target.active_cycle = object()
    if late == "not_live":
        attempt.context.is_live = lambda: False
    attempt.observe("/x", {}, None, "wrong" if late == "wrong_target" else "192.0.2.1",
                    "wrong" if late == "wrong_cycle" else "cycle")
    assert not attempt.capture.responses


def test_capture_size_limit_is_explicit_and_bounded(tmp_path):
    attempt = observer(tmp_path, max_file_bytes=4096)
    observe(attempt, {"value": "x" * 4096})
    assert attempt.capture.truncated
    assert not attempt.capture.responses
    attempt.capture.write()
    artifact = next(tmp_path.glob("*/RawFastData.json"))
    assert artifact.stat().st_size <= 4096
    assert json.loads(artifact.read_text())["truncated"]


def test_unserializable_body_never_escapes(tmp_path, caplog):
    attempt = observer(tmp_path)
    observe(attempt, {"bad": object()})
    assert attempt.capture.capture_errors == 1
    assert "error=TypeError" in caplog.text
    assert "artifact=RawFastData.json" in caplog.text


def test_session_payload_excluded_and_session_links_redacted(tmp_path):
    attempt = observer(tmp_path)
    observe(attempt, {"Id": "opaque-secret"}, url="/redfish/v1/SessionService/Sessions/opaque-secret")
    assert not attempt.capture.responses
    assert attempt.capture.excluded_auth_responses == 1
    assert "opaque-secret" not in _redact("/redfish/v1/SessionService/Sessions/opaque-secret", None)


def test_total_storage_limit_rejects_single_oversized_file(tmp_path):
    store = DebugArtifactStore(root_directory=str(tmp_path), write_raw_data=True,
                               max_total_bytes=20, max_file_bytes=1000)
    with pytest.raises(DebugArtifactError, match="MaxTotalBytes"):
        store.write("192.0.2.1", "sample", "RawFastData.json", {"value": "x" * 50})
    assert not list(tmp_path.iterdir())


def test_raw_file_uses_existing_retention(tmp_path):
    attempt = observer(tmp_path, retention_seconds=60)
    observe(attempt, {"a": 1})
    attempt.capture.write()
    path = next(tmp_path.glob("*/RawFastData.json"))
    attempt.capture.store.write("192.0.2.2", "sample", "NormalizedData.json", {},
                                now=attempt.capture.started_at + 61)
    assert not path.exists()


@pytest.mark.parametrize("key", ["Passphrase", "AuthenticationKey", "EncryptionKey", "CommunityString", "SNMPCommunityString"])
def test_additional_authentication_material_is_redacted(key):
    assert _redact({"Oem": [{key: "secret"}]}, None)["Oem"][0][key] == "***REDACTED***"


@pytest.mark.parametrize("metadata", [
    {"@odata.type": "#Session.v1_0_0.Session"},
    {"@odata.id": "/redfish/v1/SessionService/Sessions/opaque-secret"},
])
def test_redirected_session_payload_is_excluded(tmp_path, metadata):
    attempt = observer(tmp_path)
    observe(attempt, {**metadata, "Id": "opaque-secret"}, url="/redfish/v1/Other")
    assert not attempt.capture.responses
    assert attempt.capture.excluded_auth_responses == 1


def test_minimum_file_limit_retains_tiny_response_and_completed_attempt(tmp_path, caplog):
    attempt = observer(tmp_path, max_file_bytes=1024)
    metadata = dict(id=1, lane="fast", status="running", failed_requests=0,
                    started_at=1700000000.1234567)
    assert attempt.capture.add_attempt(metadata)
    attempt.metadata = metadata
    observe(attempt, {"Oem": {"label": "温度", "value": 1}})
    assert not attempt.capture.truncated
    metadata.update(status="failed_or_cancelled", failed_requests=123456789,
                    finished_at=1700000001.1234567)
    attempt.capture.write()
    artifact = next(tmp_path.glob("*/RawFastData.json"))
    assert artifact.stat().st_size <= 1024
    data = json.loads(artifact.read_text())
    assert data["responses"][0]["body"] == {"Oem": {"label": "温度", "value": 1}}
    assert data["attempts"][0] == metadata
    assert not data["truncated"]
    assert "debug_artifact_write_failed" not in caplog.text


def test_many_attempts_reserve_metadata_before_accepting_it(tmp_path, caplog):
    attempt = observer(tmp_path, max_file_bytes=1024)
    capture = attempt.capture
    accepted = 0
    for number in range(100):
        metadata = dict(id=number + 1, lane="slow", status="running", failed_requests=0,
                        started_at=1700000000.1234567)
        if capture.add_attempt(metadata):
            accepted += 1
            attempt.metadata = metadata
            if number == 0:
                observe(attempt, {"value": 1})
            # Exercise reserved status, timestamp and counter growth.
            metadata.update(status="failed_or_cancelled", failed_requests=99999999,
                            finished_at=1700000001.1234567)
        capture.write()
        artifact = next(tmp_path.glob("*/RawFastData.json"))
        assert artifact.stat().st_size <= 1024
    data = json.loads(artifact.read_text())
    assert 1 < accepted < 32
    assert len(data["attempts"]) == accepted
    assert data["responses"][0]["body"] == {"value": 1}
    assert data["truncated"]
    assert "debug_artifact_write_failed" not in caplog.text


def test_simultaneous_attempts_reserve_completion_before_responses(tmp_path, caplog):
    capture = observer(tmp_path, max_file_bytes=1024).capture
    attempts = [dict(id=i, lane=lane, status="running", failed_requests=0,
                     started_at=1700000000.1234567)
                for i, lane in enumerate(("fast", "slow"), 1)]
    for metadata in attempts:
        assert capture.add_attempt(metadata)
    capture.add_response({"body": {"value": 1}, "attempt": 1})
    capture.add_response({"body": "x" * 1024, "attempt": 2})
    for metadata in attempts:
        metadata.update(status="failed_or_cancelled", finished_at=1700000001.1234567,
                        failed_requests=10**20 - 1)
    capture.write()
    artifact = next(tmp_path.glob("*/RawFastData.json"))
    assert artifact.stat().st_size <= 1024
    data = json.loads(artifact.read_text())
    assert data["attempts"] == attempts
    assert data["responses"] == [{"body": {"value": 1}, "attempt": 1}]
    assert data["truncated"]
    assert "debug_artifact_write_failed" not in caplog.text


@pytest.mark.parametrize("value,expected", [
    ("https://user:pass@bmc/resource?query-secret#credential-fragment",
     "https://bmc/resource"),
    ("HTTPS://user:pass@bmc/resource?query-secret#credential-fragment",
     "https://bmc/resource"),
    ("See hTtPs://user:pass@bmc/resource?query-secret#credential-fragment for details",
     "See https://bmc/resource for details"),
    ("/redfish/v1/Systems/1?query-secret#credential-fragment",
     "/redfish/v1/Systems/1"),
    ("See https://user:pass@bmc/resource?query-secret#credential-fragment for details",
     "See https://bmc/resource for details"),
])
def test_get_response_url_fragments_are_absent_from_written_artifact(tmp_path, value, expected):
    attempt = observer(tmp_path)
    body = {"Oem": {"Links": [value]}}
    observe(attempt, body, url="/redfish/v1/Systems/1#request-credential")
    attempt.capture.write()
    artifact = next(tmp_path.glob("*/RawFastData.json")).read_text()
    record = json.loads(artifact)["responses"][0]
    assert record["body"]["Oem"]["Links"] == [expected]
    assert record["uri"] == "/redfish/v1/Systems/1"
    for secret in ("credential-fragment", "request-credential", "query-secret", "user:pass"):
        assert secret not in artifact
    assert body["Oem"]["Links"] == [value]


@pytest.mark.anyio
@pytest.mark.parametrize("failure_type", [None, TimeoutError, OSError])
async def test_active_get_cancellation_is_not_counted_as_request_failure(tmp_path, monkeypatch, failure_type):
    import asyncio
    from redfish_collector.core import rawCollector
    from redfish_collector.core.debug.raw_capture import active_capture
    from redfish_collector.core.targets import request_execution

    attempt = observer(tmp_path)
    attempt.metadata["failed_requests"] = 0
    attempt.capture.attempts.append(attempt.metadata)
    entered, release = asyncio.Event(), asyncio.Event()
    failure = failure_type("fixture failure") if failure_type else None

    async def pending_get(*args, **kwargs):
        entered.set()
        await release.wait()
        raise failure

    monkeypatch.setattr(request_execution, "bounded_fetch", pending_get)
    semaphore = asyncio.Semaphore(1)
    token = active_capture.set(attempt)
    try:
        task = asyncio.create_task(rawCollector.fetch(
            "/redfish/v1/Systems/1", "known-token", None, "192.0.2.1", semaphore,
            dispatcher=object(), cycle_id="cycle", byte_budget=object(),
        ))
        await asyncio.wait_for(entered.wait(), timeout=1)
        if failure is None:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            release.set()
            with pytest.raises(failure_type) as caught:
                await task
            assert caught.value is failure
    finally:
        active_capture.reset(token)
    assert not semaphore.locked()
    attempt.capture.write()
    artifact = json.loads(next(tmp_path.glob("*/RawFastData.json")).read_text())
    assert artifact["attempts"][0]["failed_requests"] == (0 if failure is None else 1)
    assert artifact["responses"] == []
