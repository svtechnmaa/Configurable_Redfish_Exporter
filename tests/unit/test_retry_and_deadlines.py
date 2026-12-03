"""T028: request/login retry + deadline tests (research.md §13)."""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest
from aiohttp import ClientConnectorError, ClientResponseError

from redfish_collector.core.security.same_target import ResponseTooLargeError
from redfish_collector.core.targets.dispatcher import PriorityRequestDispatcher
from redfish_collector.core.targets.request_execution import (
    DeadlineExceededError,
    InFlightByteBudget,
    RequestExecutionError,
    bounded_fetch,
    compute_backoff_seconds,
)


class _Response:
    def __init__(self, status: int, body: Any = None, headers: dict | None = None) -> None:
        self.status = status
        self._body = body
        self.headers = headers or {}

    async def __aenter__(self) -> "_Response":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    def raise_for_status(self) -> None:
        if self.status >= 400:
            raise ClientResponseError(None, (), status=self.status)

    async def json(self) -> Any:
        return self._body


class _ScriptedSession:
    """Serves a scripted sequence of outcomes per URL: either a `_Response`
    or an exception instance/class to raise on `__aenter__`."""

    def __init__(self, script: list[Any]) -> None:
        self._script = list(script)
        self.attempts = 0

    def _next(self, **_kwargs: Any) -> Any:
        self.attempts += 1
        outcome = self._script.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def get(self, url: str, **kwargs: Any) -> Any:
        return self._next(**kwargs)

    def post(self, url: str, **kwargs: Any) -> Any:
        return self._next(**kwargs)

    def delete(self, url: str, **kwargs: Any) -> Any:
        return self._next(**kwargs)


def _dispatcher() -> PriorityRequestDispatcher:
    return PriorityRequestDispatcher(capacity=4, max_queued_per_lane=16, fast_batch_limit=4)


def _budget() -> InFlightByteBudget:
    return InFlightByteBudget(capacity_bytes=10_000_000)


class TestRetryableFailures:
    @pytest.mark.anyio
    async def test_connection_error_retried_then_succeeds(self) -> None:
        session = _ScriptedSession([ClientConnectorError(None, OSError("boom")), _Response(200, {"ok": True})])
        result = await bounded_fetch(
            session, "https://192.0.2.10/x", canonical_host="192.0.2.10", dispatcher=_dispatcher(),
            priority="fast", cycle_id="c1", request_id="r1", byte_budget=_budget(),
            max_response_bytes=1_000_000, max_attempts=5, timeout_seconds=5, backoff_base_seconds=0.01,
            backoff_cap_seconds=1, deadline=time.monotonic() + 5,
        )
        assert result == {"ok": True}
        assert session.attempts == 2

    @pytest.mark.anyio
    async def test_timeout_retried_then_succeeds(self) -> None:
        session = _ScriptedSession([asyncio.TimeoutError(), _Response(200, {"ok": True})])
        result = await bounded_fetch(
            session, "https://192.0.2.10/x", canonical_host="192.0.2.10", dispatcher=_dispatcher(),
            priority="fast", cycle_id="c1", request_id="r1", byte_budget=_budget(),
            max_response_bytes=1_000_000, max_attempts=5, timeout_seconds=5, backoff_base_seconds=0.01,
            backoff_cap_seconds=1, deadline=time.monotonic() + 5,
        )
        assert result == {"ok": True}

    @pytest.mark.anyio
    async def test_http_429_retried(self) -> None:
        session = _ScriptedSession([_Response(429), _Response(200, {"ok": True})])
        result = await bounded_fetch(
            session, "https://192.0.2.10/x", canonical_host="192.0.2.10", dispatcher=_dispatcher(),
            priority="fast", cycle_id="c1", request_id="r1", byte_budget=_budget(),
            max_response_bytes=1_000_000, max_attempts=5, timeout_seconds=5, backoff_base_seconds=0.01,
            backoff_cap_seconds=1, deadline=time.monotonic() + 5,
        )
        assert result == {"ok": True}

    @pytest.mark.anyio
    @pytest.mark.parametrize("status", [500, 502, 503, 599])
    async def test_every_5xx_retried(self, status: int) -> None:
        session = _ScriptedSession([_Response(status), _Response(200, {"ok": True})])
        result = await bounded_fetch(
            session, "https://192.0.2.10/x", canonical_host="192.0.2.10", dispatcher=_dispatcher(),
            priority="fast", cycle_id="c1", request_id="r1", byte_budget=_budget(),
            max_response_bytes=1_000_000, max_attempts=5, timeout_seconds=5, backoff_base_seconds=0.01,
            backoff_cap_seconds=1, deadline=time.monotonic() + 5,
        )
        assert result == {"ok": True}


class TestNonRetryableFailures:
    @pytest.mark.anyio
    @pytest.mark.parametrize("status", [400, 401, 403, 404])
    async def test_permanent_4xx_not_retried(self, status: int) -> None:
        session = _ScriptedSession([_Response(status)])
        with pytest.raises(RequestExecutionError):
            await bounded_fetch(
                session, "https://192.0.2.10/x", canonical_host="192.0.2.10", dispatcher=_dispatcher(),
                priority="fast", cycle_id="c1", request_id="r1", byte_budget=_budget(),
                max_response_bytes=1_000_000, max_attempts=5, timeout_seconds=5, backoff_base_seconds=0.01,
                backoff_cap_seconds=1, deadline=time.monotonic() + 5,
            )
        assert session.attempts == 1  # no retry attempted

    @pytest.mark.anyio
    async def test_oversized_response_not_retried(self) -> None:
        session = _ScriptedSession([_Response(200, {"ok": True}, headers={"Content-Length": "999999999"})])
        with pytest.raises(ResponseTooLargeError):
            await bounded_fetch(
                session, "https://192.0.2.10/x", canonical_host="192.0.2.10", dispatcher=_dispatcher(),
                priority="fast", cycle_id="c1", request_id="r1", byte_budget=_budget(),
                max_response_bytes=1_000, max_attempts=5, timeout_seconds=5, backoff_base_seconds=0.01,
                backoff_cap_seconds=1, deadline=time.monotonic() + 5,
            )
        assert session.attempts == 1

    @pytest.mark.anyio
    async def test_exhausted_retries_raises(self) -> None:
        session = _ScriptedSession([ClientConnectorError(None, OSError("boom"))] * 5)
        with pytest.raises(RequestExecutionError):
            await bounded_fetch(
                session, "https://192.0.2.10/x", canonical_host="192.0.2.10", dispatcher=_dispatcher(),
                priority="fast", cycle_id="c1", request_id="r1", byte_budget=_budget(),
                max_response_bytes=1_000_000, max_attempts=3, timeout_seconds=5, backoff_base_seconds=0.01,
                backoff_cap_seconds=1, deadline=time.monotonic() + 5,
            )
        assert session.attempts == 3


class TestBackoffFormula:
    def test_exponential_growth(self) -> None:
        assert compute_backoff_seconds(1, base=0.5, cap=30) == 0.5
        assert compute_backoff_seconds(2, base=0.5, cap=30) == 1.0
        assert compute_backoff_seconds(3, base=0.5, cap=30) == 2.0

    def test_capped(self) -> None:
        assert compute_backoff_seconds(10, base=0.5, cap=30) == 30


class TestDeadlinePropagation:
    @pytest.mark.anyio
    async def test_deadline_already_passed_raises_without_network_call(self) -> None:
        session = _ScriptedSession([_Response(200, {"ok": True})])
        with pytest.raises(DeadlineExceededError):
            await bounded_fetch(
                session, "https://192.0.2.10/x", canonical_host="192.0.2.10", dispatcher=_dispatcher(),
                priority="fast", cycle_id="c1", request_id="r1", byte_budget=_budget(),
                max_response_bytes=1_000_000, max_attempts=5, timeout_seconds=5, backoff_base_seconds=0.01,
                backoff_cap_seconds=1, deadline=time.monotonic() - 1,
            )
        assert session.attempts == 0

    @pytest.mark.anyio
    async def test_cancellation_interrupts_backoff_sleep(self) -> None:
        session = _ScriptedSession([ClientConnectorError(None, OSError("boom"))] * 5)

        task = asyncio.create_task(
            bounded_fetch(
                session, "https://192.0.2.10/x", canonical_host="192.0.2.10", dispatcher=_dispatcher(),
                priority="fast", cycle_id="c1", request_id="r1", byte_budget=_budget(),
                max_response_bytes=1_000_000, max_attempts=5, timeout_seconds=5, backoff_base_seconds=10,
                backoff_cap_seconds=10, deadline=time.monotonic() + 60,
            )
        )
        await asyncio.sleep(0.05)  # let the first attempt fail and enter backoff sleep
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


class TestInFlightByteBudget:
    @pytest.mark.anyio
    async def test_reservation_bounds_concurrent_bodies(self) -> None:
        budget = InFlightByteBudget(capacity_bytes=100)
        await budget.reserve(60, deadline=time.monotonic() + 5)
        assert budget._in_use == 60
        # A second reservation that would exceed capacity must wait.
        waited = asyncio.Event()

        async def waiter() -> None:
            await budget.reserve(60, deadline=time.monotonic() + 5)
            waited.set()

        task = asyncio.create_task(waiter())
        await asyncio.sleep(0.01)
        assert not waited.is_set()
        budget.release(60)
        await task
        assert waited.is_set()

    @pytest.mark.anyio
    async def test_reservation_deadline_exceeded_raises(self) -> None:
        budget = InFlightByteBudget(capacity_bytes=10)
        await budget.reserve(10, deadline=time.monotonic() + 5)
        with pytest.raises(DeadlineExceededError):
            await budget.reserve(10, deadline=time.monotonic() + 0.05)

    @pytest.mark.anyio
    async def test_cancelling_a_blocked_reservation_removes_its_waiter(self) -> None:
        """Regression: cancelling the task that's blocked inside `reserve()`
        used to leak its future in `_waiters` forever — only the
        `TimeoutError` branch cleaned up, so cancellation (a different
        exception entirely) skipped cleanup and left a dead entry queued
        indefinitely while the budget stayed saturated."""
        budget = InFlightByteBudget(capacity_bytes=10)
        await budget.reserve(10, deadline=time.monotonic() + 5)  # saturate capacity

        task = asyncio.create_task(budget.reserve(10, deadline=time.monotonic() + 5))
        await asyncio.sleep(0.01)
        assert len(budget._waiters) == 1

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert budget._waiters == []

    @pytest.mark.anyio
    async def test_cancelling_a_blocked_reservation_propagates_cancellederror_not_deadline(self) -> None:
        """Only a genuine timeout must become `DeadlineExceededError` —
        cancellation must propagate as `asyncio.CancelledError` unchanged,
        never mistranslated into a deadline failure."""
        budget = InFlightByteBudget(capacity_bytes=10)
        await budget.reserve(10, deadline=time.monotonic() + 5)

        task = asyncio.create_task(budget.reserve(10, deadline=time.monotonic() + 5))
        await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert task.cancelled()
