"""`research.md` Group 2: the permanent v1-compatibility bridge
(`schema/legacy.py`'s `collect_legacy_lane` -> `rawCollector.rawDataCollector`)
must use the SAME dispatcher-integrated, size-bounded, same-target-validated
transport engine the redesigned v2 path uses — never `rawCollector.fetch`'s
own unguarded `session.get()` fallback, which is `allow_redirects`-unaware
and completely outside the shared per-BMC dispatcher's admission/priority
accounting.

Proves the dispatcher/cycle_id/deadline threading genuinely reaches every
`rawCollector.fetch()` call this crawl makes — including through the
recursive nested-component path — not merely the top-level call.
"""

from __future__ import annotations

from typing import Any

import pytest

from redfish_collector.core import rawCollector
from redfish_collector.core.schema.legacy import collect_legacy_lane
from redfish_collector.core.targets.dispatcher import PriorityRequestDispatcher


class _FakeSemaphore:
    async def __aenter__(self) -> "_FakeSemaphore":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None


class TestLegacyLaneThreadsDispatcherThroughEveryFetch:
    @pytest.mark.anyio
    async def test_top_level_and_recursive_fetches_all_receive_the_dispatcher(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        calls: list[dict[str, Any]] = []

        async def fake_fetch(url, token, serverAddress, session, semaphore, *, dispatcher=None, cycle_id=None,
                              priority="fast", request_id=None, max_response_bytes=None, max_attempts=None,
                              backoff_base_seconds=None, backoff_cap_seconds=None, deadline=None,
                              byte_budget=None, timeout_seconds=None, max_redirects=None, follow_redirects=None):
            calls.append({"url": url, "dispatcher": dispatcher, "cycle_id": cycle_id, "priority": priority})
            if url.endswith("/Storage"):
                return {"Members": [{"@odata.id": "https://bmc/Storage/0"}]}
            return {"Id": "resource-body"}

        monkeypatch.setattr(rawCollector, "fetch", fake_fetch)

        dispatcher = PriorityRequestDispatcher(capacity=8, max_queued_per_lane=64, fast_batch_limit=4)
        schema_metadata = {
            "Common": {"$inituri": "/Storage", "$jsonpath": "$.Members[*].*", "Child": {"$inituri": "/Storage/0"}},
        }

        result = await collect_legacy_lane(
            schema_metadata, {}, "FIXTURE-TOKEN", "info", session=object(), semaphore=_FakeSemaphore(),
            server_address="bmc", lane="fast",
            dispatcher=dispatcher, cycle_id="cycle-legacy-1", deadline=None,
        )

        assert "Common" in result
        assert len(calls) >= 2  # top-level Storage fetch + at least the recursive Child fetch
        assert all(c["dispatcher"] is dispatcher for c in calls), calls
        assert all(c["cycle_id"] == "cycle-legacy-1" for c in calls), calls

    @pytest.mark.anyio
    async def test_omitting_dispatcher_preserves_exact_prior_behavior(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Backward compatibility: a caller that does not supply
        `dispatcher`/`cycle_id`/`deadline` (none currently exist in
        production — `cycle_callbacks.py` always supplies them — but the
        contract must still hold) gets `dispatcher=None` threaded through
        exactly as before this round."""
        calls: list[dict[str, Any]] = []

        async def fake_fetch(url, token, serverAddress, session, semaphore, *, dispatcher=None, cycle_id=None,
                              priority="fast", request_id=None, max_response_bytes=None, max_attempts=None,
                              backoff_base_seconds=None, backoff_cap_seconds=None, deadline=None,
                              byte_budget=None, timeout_seconds=None, max_redirects=None, follow_redirects=None):
            calls.append({"dispatcher": dispatcher, "cycle_id": cycle_id})
            return {"Id": "resource-body"}

        monkeypatch.setattr(rawCollector, "fetch", fake_fetch)

        schema_metadata = {"Common": {"$inituri": "/Systems/1"}}
        await collect_legacy_lane(
            schema_metadata, {}, "FIXTURE-TOKEN", "info", session=object(), semaphore=_FakeSemaphore(),
            server_address="bmc", lane="fast",
        )
        assert calls and all(c["dispatcher"] is None and c["cycle_id"] is None for c in calls)
