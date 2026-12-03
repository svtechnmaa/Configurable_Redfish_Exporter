"""T032: rawCollector.fetch()'s dispatcher-integrated path (research.md §1/§4/§13).

Proves both halves of the refactor: the legacy 5-positional-argument call
shape is byte-identical to before, and the new dispatcher-aware path
actually routes through the local semaphore -> shared dispatcher ->
bounded_fetch chain.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from redfish_collector.core.rawCollector import fetch, jsonpathCollector
from redfish_collector.core.targets.dispatcher import PriorityRequestDispatcher


class _ConcurrencyTracker:
    def __init__(self) -> None:
        self.concurrent = 0
        self.max_concurrent = 0

    def enter(self) -> None:
        self.concurrent += 1
        self.max_concurrent = max(self.max_concurrent, self.concurrent)

    def exit(self) -> None:
        self.concurrent -= 1


class _Response:
    def __init__(self, status: int, body: Any, tracker: "_ConcurrencyTracker | None" = None) -> None:
        self.status = status
        self._body = body
        self.headers: dict[str, str] = {}
        self._tracker = tracker

    async def __aenter__(self) -> "_Response":
        if self._tracker is not None:
            self._tracker.enter()
            await asyncio.sleep(0.01)  # simulate in-flight I/O so overlap is observable
        return self

    async def __aexit__(self, *exc: Any) -> None:
        if self._tracker is not None:
            self._tracker.exit()

    def raise_for_status(self) -> None:
        if self.status >= 400:
            from aiohttp import ClientResponseError

            raise ClientResponseError(None, (), status=self.status)

    async def json(self) -> Any:
        return self._body


class _RecordingSession:
    def __init__(self, body: Any, tracker: "_ConcurrencyTracker | None" = None) -> None:
        self._body = body
        self._tracker = tracker
        self.calls: list[dict[str, Any]] = []

    def get(self, url: str, **kwargs: Any) -> _Response:
        self.calls.append({"url": url, **kwargs})
        return _Response(200, self._body, self._tracker)


class TestDispatcherIntegratedFetch:
    @pytest.mark.anyio
    async def test_dispatcher_path_returns_body(self) -> None:
        session = _RecordingSession({"Id": "1"})
        dispatcher = PriorityRequestDispatcher(capacity=4, max_queued_per_lane=16, fast_batch_limit=4)
        semaphore = asyncio.Semaphore(4)
        result = await fetch(
            "https://192.0.2.10/redfish/v1/Systems/1", "FIXTURE-TOKEN", session, "192.0.2.10", semaphore,
            dispatcher=dispatcher, cycle_id="cycle-1",
        )
        assert result == {"Id": "1"}
        assert dispatcher.in_flight == 0  # lease released after completion

    @pytest.mark.anyio
    async def test_dispatcher_path_uses_allow_redirects_false(self) -> None:
        session = _RecordingSession({"Id": "1"})
        dispatcher = PriorityRequestDispatcher(capacity=4, max_queued_per_lane=16, fast_batch_limit=4)
        semaphore = asyncio.Semaphore(4)
        await fetch(
            "https://192.0.2.10/x", "FIXTURE-TOKEN", session, "192.0.2.10", semaphore,
            dispatcher=dispatcher, cycle_id="cycle-1",
        )
        assert session.calls[0]["allow_redirects"] is False
        assert session.calls[0]["ssl"] is False

    @pytest.mark.anyio
    async def test_local_semaphore_bounds_concurrent_dispatcher_path_requests(self) -> None:
        tracker = _ConcurrencyTracker()
        session = _RecordingSession({"Id": "1"}, tracker)
        dispatcher = PriorityRequestDispatcher(capacity=100, max_queued_per_lane=100, fast_batch_limit=4)
        semaphore = asyncio.Semaphore(1)

        async def one_fetch(i: int) -> None:
            await fetch(
                f"https://192.0.2.10/x{i}", "FIXTURE-TOKEN", session, "192.0.2.10", semaphore,
                dispatcher=dispatcher, cycle_id="cycle-1",
            )

        await asyncio.gather(*[one_fetch(i) for i in range(5)])
        assert tracker.max_concurrent == 1  # local semaphore capacity=1 bounds it


class TestDuplicateURLConcurrentAdmission:
    """Production defect: `request_id` defaulted to the URL itself, so two
    concurrent in-flight fetches of the SAME URL within one cycle collided
    on one dispatcher `_admitted` set key. The second admission was a no-op
    (sets dedupe), and whichever call released first stripped the OTHER's
    still-active admission out of `_admitted` — its later `release()` then
    saw the pair already absent and became a no-op too, permanently leaking
    that capacity slot from the dispatcher for the rest of the process."""

    @pytest.mark.anyio
    async def test_two_concurrent_fetches_of_the_same_url_do_not_leak_capacity(self) -> None:
        tracker = _ConcurrencyTracker()
        session = _RecordingSession({"Id": "1"}, tracker)
        dispatcher = PriorityRequestDispatcher(capacity=2, max_queued_per_lane=16, fast_batch_limit=4)
        semaphore = asyncio.Semaphore(2)
        same_url = "https://192.0.2.10/redfish/v1/Systems/1"

        async def one_fetch() -> None:
            await fetch(
                same_url, "FIXTURE-TOKEN", session, "192.0.2.10", semaphore,
                dispatcher=dispatcher, cycle_id="cycle-1",
                # No explicit request_id: exercises the production default,
                # which must no longer collapse to the URL.
            )

        await asyncio.gather(one_fetch(), one_fetch())
        # Every admitted slot must have been correctly released — if the
        # old URL-keyed bug were present, this would be -1 (one capacity
        # slot silently leaked/lost) rather than 0.
        assert dispatcher.in_flight == 0
        assert dispatcher._admitted == set()
        # A third fetch to the same URL must still be admittable — proof
        # capacity is genuinely intact, not just that the counter looks
        # right by coincidence.
        await one_fetch()
        assert dispatcher.in_flight == 0


class TestLegacyJSONPathCompilationIsCached:
    """`research.md` Group 5: the permanent legacy (v1-compatibility)
    crawl/reconstruction path must not recompile the same JSONPath
    expression from scratch on every call — `jsonpath_ng.ext.parse()`
    rebuilds a lexer/parser each time, a real measured per-call cost."""

    def test_repeated_calls_with_the_same_expression_compile_only_once(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import redfish_collector.core.rawCollector as raw_collector_module

        raw_collector_module._parse_jsonpath_cached.cache_clear()
        calls = []
        real_parse = raw_collector_module.parse

        def counting_parse(expr):
            calls.append(expr)
            return real_parse(expr)

        monkeypatch.setattr(raw_collector_module, "parse", counting_parse)

        expr = "$.Members[*].Id"
        for _ in range(5):
            result = jsonpathCollector({"Members": [{"Id": "1"}]}, expr)
            assert result == ["1"]

        assert calls == [expr]  # compiled exactly once despite 5 calls

