"""`research.md` Group 1 (item 5): the legacy (permanent v1-compatibility)
crawl path — `rawCollector.fetch_all()` and `rawCollector.rawDataCollector()`'s
own recursive component crawl — must never log raw exception text or a
rejected link/redirect value. A `SameTargetViolation` embeds the actual
rejected value directly in its own exception message (see
`core/security/same_target.py`), so logging that exception's raw `str()`
would leak it straight into logs. Only an allow-listed event name and the
exception's own class name may be logged.
"""

from __future__ import annotations

import logging
from typing import Any

import pytest

from redfish_collector.core import rawCollector
from redfish_collector.core.security.same_target import SameTargetViolation

_SECRET_REJECTED_HOST = "evil.attacker.example.com"


class _FakeSemaphore:
    async def __aenter__(self) -> "_FakeSemaphore":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None


class TestFetchAllNeverLogsRawExceptionText:
    @pytest.mark.anyio
    async def test_fetch_all_logs_only_event_and_class_name_never_raw_message(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    ) -> None:
        async def raising_fetch(url, token, serverAddress, session, semaphore, **kwargs: Any):
            raise SameTargetViolation(f"host mismatch: {_SECRET_REJECTED_HOST!r} != 'bmc'")

        monkeypatch.setattr(rawCollector, "fetch", raising_fetch)

        with caplog.at_level(logging.ERROR):
            with pytest.raises(SameTargetViolation):
                await rawCollector.fetch_all(
                    ["https://bmc/redfish/v1/Systems/1"], "FIXTURE-TOKEN", "bmc", object(), _FakeSemaphore(),
                )

        messages = [r.getMessage() for r in caplog.records]
        assert not any(_SECRET_REJECTED_HOST in m for m in messages), messages
        assert not any("host mismatch" in m for m in messages), messages
        assert any(
            "event=fetch_all_failed" in m and "SameTargetViolation" in m for m in messages
        ), messages


class TestRawDataCollectorRecursiveCrawlNeverLogsRawExceptionText:
    @pytest.mark.anyio
    async def test_recursive_component_crawl_failure_logs_only_event_and_class_name(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Drives `rawDataCollector` into its recursive nested-component
        branch (a schema with a `$jsonpath` collection AND a nested dict
        child key) so the RECURSIVE self-call's own failure is caught by
        `rawDataCollector`'s own except block — not `fetch_all`'s."""

        async def selective_raising_fetch(
            url, token, serverAddress, session, semaphore, **kwargs: Any,
        ):
            if url.endswith("/Storage"):
                return {"Members": [{"@odata.id": "https://bmc/Storage/0"}]}
            # Only the RECURSIVE "Child" sub-schema's own (correctly, singly
            # prefixed) URL raises — the parent's own childURLList fetch for
            # the discovered member link is a different (doubly-prefixed,
            # pre-existing legacy quirk) URL string and must keep succeeding,
            # so the failure is driven specifically into the recursive
            # self-call's own except block, not `fetch_all`'s parent-level
            # call already covered by the sibling test above.
            if url == "https://bmc/Storage/0":
                raise SameTargetViolation(f"host mismatch: {_SECRET_REJECTED_HOST!r} != 'bmc'")
            return {"Id": "resource-body"}

        monkeypatch.setattr(rawCollector, "fetch", selective_raising_fetch)

        schema_metadata = {
            "$inituri": "/Storage",
            "$jsonpath": "$.Members[*].*",
            "Child": {"$inituri": "/Storage/0"},
        }

        with caplog.at_level(logging.ERROR):
            result = await rawCollector.rawDataCollector(
                "bmc", schema_metadata, {}, "FIXTURE-TOKEN", "info", object(), _FakeSemaphore(),
            )

        # Legacy behavior preserved: the recursive failure is caught and
        # logged, never propagated out of `rawDataCollector` itself.
        assert result is not None

        messages = [r.getMessage() for r in caplog.records]
        assert not any(_SECRET_REJECTED_HOST in m for m in messages), messages
        assert not any("host mismatch" in m for m in messages), messages
        assert any(
            "event=recursive_crawl_failed" in m and "SameTargetViolation" in m for m in messages
        ), messages
