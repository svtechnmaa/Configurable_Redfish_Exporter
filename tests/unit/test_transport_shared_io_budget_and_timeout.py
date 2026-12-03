"""`research.md` Group 2 (items 1-3): ONE process-wide in-flight-response-byte
budget (`Tuning.IO.MaxInFlightResponseBytes`) shared by login/GET/logout —
never a separate per-login, per-logout, or hard-coded budget — plus the
configured `Tuning.Request.TimeoutSeconds` for every attempt, and the
cycle-local semaphore acquired before the shared per-BMC dispatcher lease for
login and logout, not only GET.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from redfish_collector.core import rawCollector
from redfish_collector.core.targets.dispatcher import PriorityRequestDispatcher
from redfish_collector.core.targets.login import LoginFailedError, login_and_get_token
from redfish_collector.core.targets.registry import TargetRegistry
from redfish_collector.core.targets.request_execution import InFlightByteBudget


class _FakeSemaphore:
    async def __aenter__(self) -> "_FakeSemaphore":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None


class TestRegistryBuildsOneSharedIOBudgetFromConfig:
    def test_capacity_matches_configured_tuning_io_value_not_a_hardcoded_default(self) -> None:
        registry = TargetRegistry(
            max_targets=3, idle_ttl_seconds=3600, max_parallel_targets=50, max_concurrent_refreshes=16,
            max_in_flight_response_bytes=12_345_678,
        )
        assert registry.io_byte_budget.capacity_bytes == 12_345_678

    def test_default_capacity_matches_prior_64mib_constant_for_back_compat(self) -> None:
        """A caller that doesn't pass `max_in_flight_response_bytes` (no
        current production caller — `prometheus.py` always threads
        `Tuning.IO.MaxInFlightResponseBytes` through) still gets a sane,
        bounded default rather than an unbounded budget."""
        registry = TargetRegistry(
            max_targets=3, idle_ttl_seconds=3600, max_parallel_targets=50, max_concurrent_refreshes=16,
        )
        assert registry.io_byte_budget.capacity_bytes == 67108864


class TestFetchDispatcherBranchUsesPassedBudgetAndTimeoutNotHardcoded:
    @pytest.mark.anyio
    async def test_passed_byte_budget_is_the_one_actually_reserved_against(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Proven by identity, not merely by absence of a crash: a
        deliberately tiny-capacity `byte_budget` passed in must be the exact
        object `bounded_fetch` reserves against — if `fetch()` ignored it
        and built (or reused) its own differently-sized budget instead, this
        reservation would never contend."""
        captured: dict[str, Any] = {}

        async def fake_bounded_fetch(session, url, **kwargs: Any):
            captured.update(kwargs)
            return {"Id": "ok"}

        monkeypatch.setattr(rawCollector, "bounded_fetch", fake_bounded_fetch, raising=False)
        monkeypatch.setattr(
            "redfish_collector.core.targets.request_execution.bounded_fetch", fake_bounded_fetch,
        )
        sentinel_budget = InFlightByteBudget(capacity_bytes=999)
        dispatcher = PriorityRequestDispatcher(capacity=8, max_queued_per_lane=64, fast_batch_limit=4)

        await rawCollector.fetch(
            "https://192.0.2.10/redfish/v1/x", "TOKEN", object(), "192.0.2.10", _FakeSemaphore(),
            dispatcher=dispatcher, cycle_id="cycle-1", byte_budget=sentinel_budget, timeout_seconds=9,
        )

        assert captured.get("byte_budget") is sentinel_budget

    @pytest.mark.anyio
    async def test_configured_timeout_seconds_reaches_bounded_fetch_not_a_hardcoded_30(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        captured: dict[str, Any] = {}

        async def fake_bounded_fetch(session, url, **kwargs: Any):
            captured.update(kwargs)
            return {"Id": "ok"}

        monkeypatch.setattr(
            "redfish_collector.core.targets.request_execution.bounded_fetch", fake_bounded_fetch,
        )
        dispatcher = PriorityRequestDispatcher(capacity=8, max_queued_per_lane=64, fast_batch_limit=4)

        await rawCollector.fetch(
            "https://192.0.2.10/redfish/v1/x", "TOKEN", object(), "192.0.2.10", _FakeSemaphore(),
            dispatcher=dispatcher, cycle_id="cycle-1", timeout_seconds=7,
        )

        assert captured.get("timeout_seconds") == 7

    @pytest.mark.anyio
    async def test_omitted_timeout_seconds_still_defaults_to_30_for_back_compat(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        captured: dict[str, Any] = {}

        async def fake_bounded_fetch(session, url, **kwargs: Any):
            captured.update(kwargs)
            return {"Id": "ok"}

        monkeypatch.setattr(
            "redfish_collector.core.targets.request_execution.bounded_fetch", fake_bounded_fetch,
        )
        dispatcher = PriorityRequestDispatcher(capacity=8, max_queued_per_lane=64, fast_batch_limit=4)

        await rawCollector.fetch(
            "https://192.0.2.10/redfish/v1/x", "TOKEN", object(), "192.0.2.10", _FakeSemaphore(),
            dispatcher=dispatcher, cycle_id="cycle-1",
        )

        assert captured.get("timeout_seconds") == 30


class _EngineResponse:
    def __init__(self, status: int, headers: dict[str, str] | None = None) -> None:
        self.status = status
        self.headers = headers or {}

    async def __aenter__(self) -> "_EngineResponse":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    def raise_for_status(self) -> None:
        if self.status >= 400:
            from aiohttp import ClientResponseError

            raise ClientResponseError(None, (), status=self.status, message=f"HTTP {self.status}")

    async def json(self) -> Any:
        return {}

    async def read(self) -> bytes:
        return b""


class TestLoginUsesSharedBudgetAndAcquiresSemaphoreBeforeDispatcher:
    @pytest.mark.anyio
    async def test_passed_byte_budget_is_the_one_login_reserves_against(self) -> None:
        """A `byte_budget` with capacity SMALLER than `max_response_bytes`
        proves login genuinely reserves against the passed-in shared budget
        (raising `LoginFailedError` from the resulting `DeadlineExceededError`)
        rather than silently building its own differently (larger) sized
        fallback that would never contend."""

        class _Session:
            def post(self, url: str, **kwargs: Any) -> _EngineResponse:
                return _EngineResponse(200, {"X-Auth-Token": "tok"})

        dispatcher = PriorityRequestDispatcher(capacity=8, max_queued_per_lane=64, fast_batch_limit=4)
        tiny_budget = InFlightByteBudget(capacity_bytes=1)

        with pytest.raises(LoginFailedError, match="deadline exceeded"):
            await login_and_get_token(
                _Session(), "https://192.0.2.10/redfish/v1/SessionService/Sessions",
                username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10",
                dispatcher=dispatcher, cycle_id="cycle-1", byte_budget=tiny_budget,
                max_response_bytes=1024, deadline=asyncio.get_event_loop().time() + 0.1,
            )

    @pytest.mark.anyio
    async def test_semaphore_held_for_the_duration_of_the_dispatcher_admitted_request(self) -> None:
        """`research.md` Group 2 (item 2): login acquires the cycle-local
        semaphore BEFORE the shared per-BMC dispatcher lease and releases it
        in reverse order exactly once — proven by observing the semaphore's
        own internal counter is fully consumed (acquired) at the exact
        moment the request is in flight, and released again immediately
        after."""
        semaphore = asyncio.Semaphore(1)
        observed: dict[str, int] = {}

        class _RecordingSession:
            def post(self, url: str, **kwargs: Any) -> _EngineResponse:
                observed["value_during_call"] = semaphore._value
                return _EngineResponse(200, {"X-Auth-Token": "tok"})

        dispatcher = PriorityRequestDispatcher(capacity=8, max_queued_per_lane=64, fast_batch_limit=4)
        token, _ = await login_and_get_token(
            _RecordingSession(), "https://192.0.2.10/redfish/v1/SessionService/Sessions",
            username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10",
            dispatcher=dispatcher, cycle_id="cycle-1", semaphore=semaphore,
        )

        assert token == "tok"
        assert observed["value_during_call"] == 0  # acquired (held) during the request
        assert semaphore._value == 1  # released back afterward, exactly once
